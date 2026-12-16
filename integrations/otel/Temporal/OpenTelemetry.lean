import OpenTelemetry.Context
import OpenTelemetry.Instrumentation
import Temporal.ContextPropagation
import Temporal.Payloads
import Temporal.Logging
import Temporal.Telemetry

namespace Temporal.OpenTelemetry

open _root_.OpenTelemetry

/-- Reuse Temporal's canonical JSON string payload converter and collision
policy. Both directions are pure and safe inside replayed Workflow code. -/
def propagator : ContextPropagation.Propagator Context := {
  encode := fun context =>
    pure (context.inject.foldl (fun fields (key, val) =>
      fields.insert key (Payloads.stringPayload val)) {})
  decode := fun fields => do
    let mut headers := #[]
    for key in #["traceparent", "tracestate"] do
      if let some payload := fields[key]? then
        if payload.data.size > 2048 then throw "oversized trace propagation payload"
        let text ← Payloads.stringAt #[payload] 0 key |>.mapError (fun _ => "invalid trace propagation payload")
        headers := headers.push (key, text)
    return Context.extract headers
}

private def severity : Logging.Level → Logs.SeverityNumber
  | .trace => .trace | .debug => .debug | .info => .info | .warn => .warn | .error => .error

private def metadata (entry : Logging.Metadata) : Array Attribute := #[
  .string "temporal.namespace" entry.temporalNamespace,
  .string "temporal.task_queue" entry.taskQueue,
  .string "temporal.workflow.id" entry.workflowId,
  .string "temporal.workflow.run_id" entry.runId,
  .string "temporal.workflow.type" entry.workflowType,
  .string "temporal.activity.id" entry.activityId,
  .string "temporal.activity.type" entry.activityType,
  .string "temporal.operation" entry.operation
]

/-- Replay suppression remains at Temporal's event boundary. Even a caller
that forwards a replay-tagged event directly cannot emit it externally. -/
def loggingSink (logger : Logs.Logger) (context : Context := {})
    (nowUnixNano : IO UInt64 := pure 0) : Logging.Sink := {
  emit := fun entry => do
    if entry.replaying then return
    let observed ← nowUnixNano
    let time := entry.timestamp.map (fun stamp =>
      (stamp.seconds.toInt * 1000000000 + stamp.nanos.toInt).toNat.toUInt64) |>.getD observed
    let fields := entry.fields.foldl (fun output field =>
      if field.key.isEmpty then output else
        (output.filter (·.key != field.key)).push (.string field.key field.value)) #[]
    logger.failureIsolated.emit (context.correlate {
      timeUnixNano := time
      observedTimeUnixNano := observed
      severityNumber := severity entry.level
      scope := { name := "temporal-sdk-lean" }
      body := some (.string entry.message)
      attributes := metadata entry.metadata |>.push (.kvlist "temporal.fields" fields)
    })
}

private def operationLabels : Telemetry.Operation → Metrics.Labels
  | .client operation => #[("scope", "client"), ("operation", reprStr operation)]
  | .worker operation => #[("scope", "worker"), ("operation", reprStr operation)]

/-- Reuse existing SDK telemetry hooks; no per-workflow IDs enter metric labels.
These callbacks lack invocation IDs, so they intentionally do not fabricate
span pairing across concurrent operations. Use `hostOperation` for spans. -/
def telemetrySink (meter : Metrics.Meter) : IO Telemetry.Sink := do
  let started ← meter.counter "temporal_sdk_operations_started_total"
  let completed ← meter.counter "temporal_sdk_operations_completed_total"
  return {
    emit := fun entry => do
      let labels := operationLabels entry.operation
      match entry.phase, entry.outcome with
      | .started, none => let _ ← started.record 1 labels; pure ()
      | .completed, some outcome =>
          let result := match outcome with | .succeeded => "success" | .failed => "error"
          let _ ← completed.record 1 (labels.push ("outcome", result))
          pure ()
      | _, _ => pure ()
  }

/-- Wrap an actual host-side Client/Activity/Worker invocation, with explicit
parentage and exact typed-error semantics. Never invoke inside Workflow replay. -/
def hostOperation (ops : Instrumentation.Operations) (operation : String)
    (context : Context) (action : Context → IO (Except ε α)) : IO (Except ε α) :=
  ops.runExcept "temporal" operation .client context action

open Temporal.Worker.Runtime in
/-- Trace one Activity invocation under its incoming Workflow parent. The
handler receives the child context for further propagation. Both transport
errors and unsuccessful terminal replies mark the span as failed, preserving
the exact original reply for Worker settlement. -/
def activityInterceptor (ops : Instrumentation.Operations)
    (handler : Context → ActivityContext → IO (Except String ActivityReply))
    (activity : ActivityContext) : IO (Except String ActivityReply) := do
  let parent := (propagator.extract activity.task.header).toOption.getD {}
  let result : Except (Except String ActivityReply) ActivityReply ←
    ops.runExcept "temporal" "activity" .consumer parent fun child => do
      let reply ← handler child activity
      match reply with
      | .ok value =>
          if Temporal.Worker.Interceptor.activityOutcome value == .succeeded then
            return .ok value
          return .error reply
      | .error _ => return .error reply
  return match result with | .ok value => .ok value | .error reply => reply

end Temporal.OpenTelemetry
