import Temporal.Telemetry
import Temporal.Telemetry.Prometheus

namespace Temporal.Test.Telemetry

open Temporal.Telemetry

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def testStructuredAdapters : IO Unit := do
  let events ← IO.mkRef (#[] : Array Event)
  let sink : Sink := { emit := fun event => events.modify (·.push event) }
  let client := sink.clientInterceptor
  let worker := sink.workerInterceptor
  expect ((← client.before .startWorkflow).isOk)
    "telemetry Client adapter rejected an operation"
  client.after .startWorkflow .succeeded
  expect ((← worker.before .workflowSessionAdvance).isOk)
    "telemetry Worker adapter rejected an operation"
  worker.after .workflowSessionAdvance .failed
  expect ((← events.get) == #[
    { operation := .client .startWorkflow, phase := .started },
    {
      operation := .client .startWorkflow
      phase := .completed
      outcome := some .succeeded
    },
    { operation := .worker .workflowSessionAdvance, phase := .started },
    {
      operation := .worker .workflowSessionAdvance
      phase := .completed
      outcome := some .failed
    },
  ]) "telemetry adapters changed event order, scope, phase, or outcome"

open Temporal.Worker.Runtime in
private def testActivityReplyOutcomes : IO Unit := do
  let events ← IO.mkRef (#[] : Array Event)
  let sink : Sink := { emit := fun event => events.modify (·.push event) }
  let base := Handlers.ofActivityRegistry Registry.empty
  let context : ActivityContext := {
    task := { activity_type := some { name := "missing" } }
    shutdown := ← Grpc.Cancellation.create
    cancellation := ← Grpc.Cancellation.create
    cancellationInfo := pure none
    heartbeat := fun _ => pure (.ok ())
  }
  let check := fun (handlers : Handlers) (expected : Outcome) => do
    events.set #[]
    let intercepted := Temporal.Worker.Interceptor.intercept handlers
      #[sink.workerInterceptor]
    let reply ← intercepted.activity context
    expect ((← events.get) == #[
      { operation := .worker .activity, phase := .started },
      { operation := .worker .activity, phase := .completed, outcome := some expected }
    ]) s!"Activity telemetry did not report {repr expected}"
    pure reply
  -- Registry dispatch returns a terminal failure inside a successful dispatch.
  let .ok (.failed failure) ← check base .failed
    | fail "telemetry replaced the registry's failed Activity reply"
  expect (failure.«message».contains "missing")
    "telemetry lost the failed Activity diagnostic"
  let checkReply := fun (reply : Except String ActivityReply) =>
    check { base with activity := fun _ => pure reply }
  let .ok (.canceled _) ← checkReply (.ok (.canceled none)) .failed
    | fail "telemetry replaced a canceled Activity reply"
  let .error "rejected" ← checkReply (.error "rejected") .failed
    | fail "telemetry replaced an Activity handler error"
  let .ok (.completed _) ← checkReply (.ok (.completed none)) .succeeded
    | fail "telemetry replaced a completed Activity reply"
  let .ok .willCompleteAsync ← checkReply (.ok .willCompleteAsync) .succeeded
    | fail "telemetry replaced an asynchronous Activity reply"

private def testSinkFailureIsolation : IO Unit := do
  let sink : Sink := {
    emit := fun _ => throw (IO.userError "collector unavailable")
  }
  let client := sink.clientInterceptor
  let worker := sink.workerInterceptor
  expect ((← client.before .queryWorkflow).isOk)
    "failing telemetry sink rejected a Client operation"
  client.after .queryWorkflow .failed
  expect ((← worker.before .activity).isOk)
    "failing telemetry sink rejected a Worker operation"
  worker.after .activity .succeeded

private def testPrometheusExporter : IO Unit := do
  let exporter ← Temporal.Telemetry.Prometheus.Exporter.create
  let sink := exporter.sink
  let client := sink.clientInterceptor
  let worker := sink.workerInterceptor
  expect ((← client.before .startWorkflow).isOk)
    "Prometheus exporter rejected a Client start"
  client.after .startWorkflow .succeeded
  expect ((← client.before .startWorkflow).isOk)
    "Prometheus exporter rejected a repeated Client start"
  client.after .startWorkflow .failed
  expect ((← worker.before .activity).isOk)
    "Prometheus exporter rejected a Worker start"
  worker.after .activity .succeeded
  let rendered ← exporter.render
  expect (rendered.contains "# TYPE temporal_sdk_operations_started_total counter" &&
      rendered.contains "scope=\"client\",operation=\"startWorkflow\"} 2" &&
      rendered.contains "operation=\"startWorkflow\",outcome=\"succeeded\"} 1" &&
      rendered.contains "operation=\"startWorkflow\",outcome=\"failed\"} 1" &&
      rendered.contains "scope=\"worker\",operation=\"activity\"} 1")
    s!"Prometheus exposition changed: {rendered}"

def run : IO Unit := do
  testStructuredAdapters
  testActivityReplyOutcomes
  testSinkFailureIsolation
  testPrometheusExporter
  IO.println "Temporal telemetry tests passed"

end Temporal.Test.Telemetry

def main : IO Unit :=
  Temporal.Test.Telemetry.run
