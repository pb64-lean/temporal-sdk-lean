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
  let _ := Temporal.OpenTelemetry.propagator.workflowInterceptor context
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
  check ((← tracing.shutdown).isOk) "trace drain"
  let recorded ← traceOutput.atomically get
  check ((recorded[0]?).map (·.status) == some (.error "operation failed")) "typed error marks span failed"
  IO.println "Temporal OpenTelemetry integration passed"
