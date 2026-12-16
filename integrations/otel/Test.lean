import Temporal.OpenTelemetry
import OpenTelemetry.SDK.Metrics
import OpenTelemetry.SDK.Trace

private def check (ok : Bool) (detail : String) : IO Unit :=
  unless ok do throw (IO.userError detail)

def main : IO Unit := do
  let parent := "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
  let context := OpenTelemetry.Context.extract #[("traceparent", parent), ("tracestate", "vendor=x")]
  let .ok header := Temporal.OpenTelemetry.propagator.inject context
    | throw (IO.userError "context injection failed")
  check ((Temporal.OpenTelemetry.propagator.extract (some header)).toOption == some context) "canonical payload round trip"
  check (!(Temporal.OpenTelemetry.propagator.inject context (some header)).isOk) "collision policy preserved"
  let interceptor := Temporal.OpenTelemetry.propagator.workflowInterceptor context
  let seq := Temporal.Workflow.Activation.OperationSeq.ofNat 1
  let tenant := Temporal.Payloads.stringPayload "acme"
  let .ok (.createActivityWithMetadata _ _ attrs _ _) :=
      Temporal.Workflow.Interceptor.interceptOutbound #[interceptor]
        (.createActivityWithMetadata seq .TRY_CANCEL {
          header := some { fields := (Std.HashMap.emptyWithCapacity 1).insert "tenant" tenant }
        } { summary := some (Temporal.Payloads.stringPayload "charge") })
    | throw (IO.userError "Workflow interceptor lost summarized Activity")
  let some propagated := attrs.header | throw (IO.userError "missing Activity header")
  for (key, value) in #[("traceparent", parent), ("tracestate", "vendor=x"), ("tenant", "acme")] do
    let some payload := propagated.fields[key]? | throw (IO.userError s!"missing {key}")
    check ((Temporal.Payloads.stringAt #[payload] 0 key).toOption == some value) s!"wrong {key}"
  check (!(Temporal.Workflow.Interceptor.interceptOutbound #[interceptor]
    (.createActivityWithMetadata seq .TRY_CANCEL attrs {})).isOk) "interceptor accepted a collision"
  let logs ← Std.Mutex.new (#[] : Array OpenTelemetry.Logs.Event)
  let sink := Temporal.OpenTelemetry.loggingSink ⟨fun event => logs.atomically (modify (·.push event))⟩ context (pure 100)
  sink.emit { level := .info, source := .workflow, «message» := "replay", replaying := true }
  check ((← logs.atomically get).isEmpty) "replay must not export"
  sink.emit { level := .info, source := .activity, «message» := "activity" }
  check ((← logs.atomically get).size == 1) "live logs export"
  let provider ← OpenTelemetry.SDK.Metrics.Provider.create {} (pure 100)
  let telemetry ← Temporal.OpenTelemetry.telemetrySink provider.meter
  let client := telemetry.clientInterceptor
  check ((← client.before .startWorkflow).isOk) "telemetry before"
  client.after .startWorkflow .succeeded
  let snapshot ← provider.collect
  check (snapshot.metrics.size == 2 && snapshot.metrics.all (·.points.size == 1)) "existing telemetry adapter"
  let traceOutput ← Std.Mutex.new (#[] : Array OpenTelemetry.Trace.SpanData)
  let tracing ← OpenTelemetry.SDK.Trace.Provider.create {} {
    nowUnixNano := pure 100, randomBytes := fun n => pure ⟨Array.replicate n 1⟩
  } { exportBatch := fun _ spans => do traceOutput.atomically (modify (· ++ spans)); return .success }
  let ops ← OpenTelemetry.Instrumentation.Operations.create tracing.tracer provider.meter (pure 100)
  let result : Except String Nat ← Temporal.OpenTelemetry.hostOperation ops "activity" context
    (fun _ => pure (.error "original failure"))
  check (match result with | .error error => error == "original failure" | .ok _ => false) "typed application error preserved"
  let some remote := context.span | throw (IO.userError "invalid test traceparent")
  let activity : Temporal.Worker.Runtime.ActivityContext := {
    task := { header := attrs.header }
    shutdown := ← Grpc.Cancellation.create
    cancellation := ← Grpc.Cancellation.create
    cancellationInfo := pure none
    heartbeat := fun _ => pure (.ok ())
  }
  let base := Temporal.Worker.Runtime.Handlers.ofActivityRegistry .empty
  let handlers := Temporal.Worker.Interceptor.intercept { base with
    activity := Temporal.OpenTelemetry.activityInterceptor ops fun child incoming => do
      check (child.span.any fun span => span.traceId == remote.traceId &&
        span.spanId != remote.spanId && span.traceState == "vendor=x") "wrong Activity context"
      check ((Temporal.OpenTelemetry.propagator.extract incoming.task.header).toOption ==
        some context) "Activity did not receive Workflow headers"
      return .ok (.failed { «message» := "payment declined" })
  } #[telemetry.workerInterceptor]
  let .ok (.failed failure) ← handlers.activity activity
    | throw (IO.userError "Activity interceptor changed failed reply")
  check (failure.«message» == "payment declined") "Activity failure was replaced"
  let metrics ← provider.collect
  let some completed := metrics.metrics.find? (·.descriptor.name == "temporal_sdk_operations_completed_total")
    | throw (IO.userError "missing completion counter")
  let worker := completed.points.filter (·.labels.contains ("scope", "worker"))
  check (worker.size == 1 && worker.any fun point =>
    point.labels.contains ("operation", reprStr Temporal.Worker.Interceptor.Operation.activity) &&
    point.labels.contains ("outcome", "error") && point.value == 1) "failed Activity metric"
  check ((← tracing.shutdown).isOk) "trace drain"
  let recorded ← traceOutput.atomically get
  check ((recorded[0]?).map (·.status) == some (.error "operation failed")) "typed error marks span failed"
  check (recorded.size == 2 && recorded.any fun span =>
    span.kind == .consumer && span.name == "activity" && span.parentRemote &&
    span.context.traceId == remote.traceId && span.parentSpanId == remote.spanId &&
    span.status == .error "operation failed") "failed Activity span lost parent or status"
  IO.println "Temporal OpenTelemetry integration passed"
