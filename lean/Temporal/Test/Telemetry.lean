import Temporal.Telemetry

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

def run : IO Unit := do
  testStructuredAdapters
  testSinkFailureIsolation
  IO.println "Temporal telemetry tests passed"

end Temporal.Test.Telemetry

def main : IO Unit :=
  Temporal.Test.Telemetry.run
