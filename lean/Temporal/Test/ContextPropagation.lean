import Temporal.ContextPropagation
import Temporal.Payloads

namespace Temporal.Test.ContextPropagation

open Temporal.ContextPropagation

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def tracePropagator : Propagator String := {
  encode := fun traceId => pure <|
    (Std.HashMap.emptyWithCapacity 1).insert
      "trace-id" (Temporal.Payloads.stringPayload traceId)
  decode := fun fields => do
    let some payload := fields["trace-id"]?
      | throw "trace-id is absent"
    Temporal.Payloads.stringAt #[payload] 0 "trace context"
      |>.mapError fun error => toString (repr error)
}

private def payloadText (header : Header) (key : String) : IO String := do
  let some payload := header.fields[key]?
    | fail s!"missing Header field '{key}'"
  match Temporal.Payloads.stringAt #[payload] 0 "trace context" with
  | Except.ok value => pure value
  | .error error => fail s!"invalid Header field '{key}': {repr error}"

private def testRoundTripAndMerge : IO Unit := do
  let base : Header := {
    fields := (Std.HashMap.emptyWithCapacity 1).insert
      "tenant" (Temporal.Payloads.stringPayload "acme")
  }
  let injected ← getOk "context injection failed" <|
    tracePropagator.inject "trace-7" (some base)
  expect ((← payloadText injected "tenant") == "acme")
    "context injection discarded an unrelated caller Header"
  expect ((← payloadText injected "trace-id") == "trace-7")
    "context injection changed the propagated value"
  let extracted ← getOk "context extraction failed" <|
    tracePropagator.extract (some injected)
  expect (extracted == "trace-7")
    "context propagation did not round-trip"

private def testCollisionPolicies : IO Unit := do
  let base : Header := {
    fields := (Std.HashMap.emptyWithCapacity 1).insert
      "trace-id" (Temporal.Payloads.stringPayload "caller")
  }
  match tracePropagator.inject "propagated" (some base) with
  | .error (.collision "trace-id") => pure ()
  | _ => fail "default collision policy did not reject"
  let preserved ← getOk "preserve collision failed" <|
    tracePropagator.inject "propagated" (some base) .preserve
  expect ((← payloadText preserved "trace-id") == "caller")
    "preserve collision policy replaced the caller field"
  let overwritten ← getOk "overwrite collision failed" <|
    tracePropagator.inject "propagated" (some base) .overwrite
  expect ((← payloadText overwritten "trace-id") == "propagated")
    "overwrite collision policy retained the caller field"

private def testValidationAndDecodeFailure : IO Unit := do
  let invalidPropagator : Propagator Unit := {
    encode := fun _ => pure <|
      (Std.HashMap.emptyWithCapacity 1).insert "" {}
    decode := fun _ => pure ()
  }
  match invalidPropagator.inject () with
  | .error (.unsafeKey "") => pure ()
  | _ => fail "unsafe propagation key was accepted"
  match tracePropagator.extract none with
  | .error (.decode "trace-id is absent") => pure ()
  | _ => fail "missing propagated context was not classified"

private def propagatedFields
    (fields : Fields) (detail : String) : IO Unit := do
  let header : Header := { fields }
  expect ((← payloadText header "trace-id") == "trace-automatic") detail

private def testWorkflowInterceptor : IO Unit := do
  let interceptor := tracePropagator.workflowInterceptor "trace-automatic"
  let seq := Temporal.Workflow.Activation.OperationSeq.ofNat 1
  let activity ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createActivity seq .TRY_CANCEL {}) with
    | .ok action => pure action
    | .error detail => fail s!"Activity propagation failed: {detail}"
  match activity with
  | .createActivity _ _ attributes _ =>
      let some header := attributes.header
        | fail "Activity propagation omitted Header"
      propagatedFields header.fields "Activity propagation changed context"
  | _ => fail "Activity propagation changed action family"

  let localActivity ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createLocalActivity seq {}) with
    | .ok action => pure action
    | .error detail => fail s!"Local Activity propagation failed: {detail}"
  match localActivity with
  | .createLocalActivity _ request _ =>
      propagatedFields request.headers
        "Local Activity propagation changed context"
  | _ => fail "Local Activity propagation changed action family"

  let child ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createChild seq {}) with
    | .ok action => pure action
    | .error detail => fail s!"Child propagation failed: {detail}"
  match child with
  | .createChild _ attributes _ _ =>
      let some header := attributes.header
        | fail "Child propagation omitted Header"
      propagatedFields header.fields "Child propagation changed context"
  | _ => fail "Child propagation changed action family"

  let external ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createExternalSignal seq {}) with
    | .ok action => pure action
    | .error detail => fail s!"external Signal propagation failed: {detail}"
  match external with
  | .createExternalSignal _ attributes _ =>
      let some header := attributes.header
        | fail "external Signal propagation omitted Header"
      propagatedFields header.fields "external Signal propagation changed context"
  | _ => fail "external Signal propagation changed action family"

  let continued ← match Temporal.Workflow.Interceptor.interceptTerminal
      #[interceptor] (.continueAsNewRequest {}) with
    | .ok intent => pure intent
    | .error detail => fail s!"Continue-As-New propagation failed: {detail}"
  match continued with
  | .continueAsNewRequest request =>
      propagatedFields request.headers
        "Continue-As-New propagation changed context"
  | _ => fail "Continue-As-New propagation changed terminal family"

  let rawContinued ← match Temporal.Workflow.Interceptor.interceptTerminal
      #[interceptor] (.continueAsNew {}) with
    | .ok intent => pure intent
    | .error detail => fail s!"raw Continue-As-New propagation failed: {detail}"
  match rawContinued with
  | .continueAsNew attributes =>
      let some header := attributes.header
        | fail "raw Continue-As-New propagation omitted Header"
      propagatedFields header.fields
        "raw Continue-As-New propagation changed context"
  | _ => fail "raw Continue-As-New propagation changed terminal family"

  let repeated ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createActivity seq .TRY_CANCEL {}) with
    | .ok action => pure action
    | .error detail => fail s!"replayed Activity propagation failed: {detail}"
  match activity, repeated with
  | .createActivity _ _ left _, .createActivity _ _ right _ =>
      let some leftHeader := left.header
        | fail "initial replay-stability action omitted Header"
      let some rightHeader := right.header
        | fail "repeated replay-stability action omitted Header"
      expect ((← payloadText leftHeader "trace-id") ==
          (← payloadText rightHeader "trace-id") &&
          leftHeader.fields.size == rightHeader.fields.size)
        "identical replay input changed propagated Header"
  | _, _ => fail "replayed propagation changed action family"

  let colliding : Header := {
    fields := (Std.HashMap.emptyWithCapacity 1).insert
      "trace-id" (Temporal.Payloads.stringPayload "caller")
  }
  match Temporal.Workflow.Interceptor.interceptOutbound #[interceptor]
      (.createActivity seq .TRY_CANCEL { header := some colliding }) with
  | .error detail =>
      expect (detail.contains "collision" && detail.contains "trace-id")
        "propagation collision lost its key"
  | .ok _ => fail "default Workflow propagation collision was accepted"

open Temporal.Workflow

private def codec : Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun input =>
    if input.payloads.isEmpty then pure ()
    else throw (.payloadCount "workflow input" 0 input.payloads.size)
}

private def firstTask (inputs : Array Replay.Event := #[]) : Engine.WorkflowTask :=
  let scheduled := 2 + Int64.ofNat inputs.size
  {
    task_token := "token".toUTF8
    workflow_execution := some { workflow_id := "workflow", run_id := "run" }
    workflow_type := some { name := "Parent" }
    workflow_execution_task_queue := some { name := "parent-queue" }
    started_event_id := scheduled + 1
    history := some { events := #[
      { event_id := 1
        event_type := Proto.eventWorkflowExecutionStarted
        attributes := some (.workflow_execution_started_event_attributes {
          workflow_type := some { name := "Parent" }
          original_execution_run_id := "run", first_execution_run_id := "run"
          attempt := 1
        }) }
    ] ++ inputs ++ #[
      { event_id := scheduled
        event_type := Proto.eventWorkflowTaskScheduled
        attributes := some (.workflow_task_scheduled_event_attributes { attempt := 1 }) },
      { event_id := scheduled + 1
        event_type := Proto.eventWorkflowTaskStarted
        event_time := some { seconds := 10 }
        attributes := some (.workflow_task_started_event_attributes {
          scheduled_event_id := scheduled
        }) }
    ] }
  }

open _root_.temporal.api.command.v1.Command.attributes_Type in
private def testSummarizedWorkflowOperations : IO Unit := do
  let registered : Registered Unit Unit := {
    inputCodec := codec
    resultCodec := codec
    interceptors := #[tracePropagator.workflowInterceptor "trace-automatic"]
    workflow := fun _ => do
      let _ ← Activity.startTyped {
        name := "Charge", inputCodec := codec, outputCodec := codec
      } () { closeTimeouts := .startToClose { seconds := 5 }, summary := "charge" }
      let _ ← Child.startTyped {
        name := "Child", inputCodec := codec, resultCodec := codec
      } () { workflowId := "child", staticSummary := "child" }
      let _ ← Timer.startForWithOptions { seconds := 1 } { summary := "timer" }
      let _ ← External.signalTyped { name := "Ready", inputCodec := codec } () {
        execution := { workflow_id := "external" }
        summary := "signal"
      }
      Workflow.quiesce
  }
  let result ← match Engine.run "payments" registered.frontend firstTask with
    | .ok result => pure result
    | .error error => fail s!"summarized Workflow failed: {repr error}"
  let commands := result.completion.commands
  expect (commands.map (fun cmd => (cmd.user_metadata.bind (·.summary)).map (·.data)) ==
      #["charge", "child", "timer", "signal"].map (fun s =>
        some (Payloads.stringPayload s).data))
    "propagation changed summaries or command order"
  let #[some (schedule_activity_task_command_attributes activity),
        some (start_child_workflow_execution_command_attributes child),
        some (start_timer_command_attributes timer),
        some (signal_external_workflow_execution_command_attributes signal)] :=
      commands.map (·.attributes)
    | fail "propagation changed summarized command families"
  for queue in #[activity.task_queue, child.task_queue] do
    expect (queue.any fun q =>
        q.name == "parent-queue" && q.kind == Proto.taskQueueKindNormal)
      "summarized command omitted inherited queue"
  for header in #[activity.header, child.header, signal.header] do
    let some header := header | fail "summarized command omitted Header"
    propagatedFields header.fields "summarized command lost propagated context"
  expect (timer.timer_id == "temporal-lean-timer-3")
    "propagation changed the summarized Timer identity"

private def testSummarizedUpdateActivity : IO Unit := do
  let registered : Registered Unit Unit := {
    inputCodec := codec
    resultCodec := codec
    interceptors := #[tracePropagator.workflowInterceptor "trace-automatic"]
    workflow := fun _ => Workflow.quiesce
    asyncUpdate := some {
      handle := fun _ update => pure do
        let _ ← Activity.startTyped {
          name := "Charge", inputCodec := codec, outputCodec := codec
        } () {
          closeTimeouts := .startToClose { seconds := 5 }
          summary := "update charge"
          header := update.request.input.bind (·.header)
        }
        pure {}
    }
  }
  let task := fun (key : String) => firstTask #[{
    event_id := 2
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED
    attributes := some (.workflow_execution_update_admitted_event_attributes {
      request := some {
        «meta» := some { update_id := "update-1" }
        input := some {
          name := "charge"
          header := some {
            fields := (Std.HashMap.emptyWithCapacity 1).insert
              key (Payloads.stringPayload "caller")
          }
        }
      }
    })
  }]
  let result ← match Engine.run "payments" registered.frontend (task "tenant") with
    | .ok result => pure result
    | .error error => fail s!"summarized Update failed: {repr error}"
  expect (result.completion.messages.map (·.id) ==
      #["update-1/request/accept", "update-1/request/complete"])
    "Update did not accept and complete around the Activity"
  let some command := result.completion.commands[1]?
    | fail "Update omitted the Activity"
  let some (.schedule_activity_task_command_attributes activity) := command.attributes
    | fail "Update changed Activity command order"
  expect ((command.user_metadata.bind (·.summary)).map (·.data) ==
      some (Payloads.stringPayload "update charge").data)
    "Update lost the Activity summary"
  expect (activity.task_queue.any (·.name == "parent-queue"))
    "Update lost the inherited Activity task queue"
  let some header := activity.header | fail "Update omitted the Activity Header"
  propagatedFields header.fields "Update lost propagated Activity context"
  expect ((← payloadText header "tenant") == "caller")
    "propagation discarded the forwarded Update Header"
  match Engine.run "payments" registered.frontend (task "trace-id") with
  | .error (.frontendFailure 4 (.scheduler (.driverAbort (.handlerFailure detail)))) =>
      expect (detail.contains "collision" && detail.contains "trace-id")
        "Update Header collision lost its key"
  | .error error => fail s!"unexpected Update error: {repr error}"
  | .ok _ => fail "summarized Update Activity bypassed collision rejection"

private def testSummarizedHeaderCollisions : IO Unit := do
  let interceptor := tracePropagator.workflowInterceptor "trace-automatic"
  let seq := Activation.OperationSeq.ofNat 1
  let metadata : Command.UserMetadata := {
    summary := some (Payloads.stringPayload "summary")
  }
  let actions : Array Action.Action := #[
    .createActivityWithMetadata seq .TRY_CANCEL {} metadata,
    .createLocalActivityWithMetadata seq {} metadata,
    .createChildWithMetadata seq {} metadata,
    .createExternalSignalWithMetadata seq {} metadata
  ]
  for action in actions do
    let injected ← match interceptor.outbound action with
      | .ok value => pure value
      | .error detail => fail s!"summarized propagation failed: {detail}"
    if let .createLocalActivityWithMetadata .. := action then
      match injected with
      | .createLocalActivityWithMetadata _ request actual _ =>
          propagatedFields request.headers "summarized Local Activity lost context"
          expect actual.summary.isSome "Local Activity lost summary"
      | _ => fail "propagation changed summarized Local Activity kind"
    match interceptor.outbound injected with
    | .error detail =>
        expect (detail.contains "collision" && detail.contains "trace-id")
          "summarized propagation collision lost its key"
    | .ok _ => fail "summarized action bypassed collision rejection"

def run : IO Unit := do
  testRoundTripAndMerge
  testCollisionPolicies
  testValidationAndDecodeFailure
  testWorkflowInterceptor
  testSummarizedWorkflowOperations
  testSummarizedUpdateActivity
  testSummarizedHeaderCollisions
  IO.println "Temporal context propagation tests passed"

end Temporal.Test.ContextPropagation

def main : IO Unit :=
  Temporal.Test.ContextPropagation.run
