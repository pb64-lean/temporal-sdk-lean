import Temporal.Client.Interceptor

namespace Temporal.Test.ClientInterceptor

open Temporal.ClientInterceptor
open Temporal.WorkflowClient

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def append (events : IO.Ref (Array String)) (event : String) : IO Unit :=
  events.modify (·.push event)

private def baseService
    (starts : IO.Ref Nat)
    (signals : IO.Ref Nat) : Service := {
  start := fun request => do
    starts.modify (· + 1)
    pure (.ok {
      workflowId := request.workflow_id
      runId := "run-1"
    })
  describe := fun request => pure (.ok {
    workflowId := request.execution.map (·.workflow_id) |>.getD ""
    runId := request.execution.map (·.run_id) |>.getD ""
  })
  requestCancel := fun _ => pure (.ok ())
  signal := fun _ => do
    signals.modify (· + 1)
    pure (.ok ())
  getClosePage := fun _ _ => pure (.error (.transport .channelClosed))
}

private def recording
    (name : String) (events : IO.Ref (Array String)) : Interceptor := {
  before := fun operation => do
    append events s!"{name}:before:{repr operation}"
    pure (.ok ())
  after := fun operation outcome =>
    append events s!"{name}:after:{repr operation}:{repr outcome}"
}

private def testNestedOrdering : IO Unit := do
  let events ← IO.mkRef #[]
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let service := intercept (baseService starts signals) #[
    recording "outer" events,
    recording "inner" events,
  ]
  let result ← service.start { workflow_id := "workflow-1" }
  expect result.isOk "intercepted Start did not preserve success"
  expect ((← starts.get) == 1) "intercepted Start changed transport cardinality"
  expect ((← events.get) == #[
      "outer:before:Temporal.ClientInterceptor.Operation.startWorkflow",
      "inner:before:Temporal.ClientInterceptor.Operation.startWorkflow",
      "inner:after:Temporal.ClientInterceptor.Operation.startWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
      "outer:after:Temporal.ClientInterceptor.Operation.startWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "client interceptors did not nest in declaration order"

private def testRejectionAndOuterUnwind : IO Unit := do
  let events ← IO.mkRef #[]
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let rejectSignal : Interceptor := {
    before := fun operation =>
      if operation == .signalWorkflow then pure (.error "policy denied signal")
      else pure (.ok ())
  }
  let service := intercept (baseService starts signals) #[
    recording "outer" events,
    rejectSignal,
    recording "unreached" events,
  ]
  match ← service.signal {} with
  | .error (.interceptor "policy denied signal") => pure ()
  | _ => fail "interceptor rejection lost its typed client error"
  expect ((← signals.get) == 0) "rejected operation reached transport"
  expect ((← events.get) == #[
      "outer:before:Temporal.ClientInterceptor.Operation.signalWorkflow",
      "outer:after:Temporal.ClientInterceptor.Operation.signalWorkflow:Temporal.ClientInterceptor.Outcome.failed",
    ]) "rejection did not unwind only entered outer interceptors"

private def testAfterFailureIsolation : IO Unit := do
  let events ← IO.mkRef #[]
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let brokenAfter : Interceptor := {
    after := fun _ _ => throw (IO.userError "telemetry sink unavailable")
  }
  let service := intercept (baseService starts signals) #[
    brokenAfter,
    recording "inner" events,
  ]
  let result ← service.start { workflow_id := "workflow-2" }
  expect result.isOk "after-hook exception replaced successful SDK result"
  expect ((← events.get).size == 2)
    "inner interceptor did not complete around isolated after-hook failure"

private def testTypedUpdateRejections : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let rejectAll : Interceptor := {
    before := fun _ => pure (.error "maintenance")
  }
  let service := intercept (baseService starts signals) #[rejectAll]
  let cancellation ← Temporal.Cancellation.create
  match ← service.updateWorkflowExecution cancellation {} with
  | .error (.client (.interceptor "maintenance")) => pure ()
  | _ => fail "Update interceptor rejection used the wrong error boundary"
  match ← service.executeUpdateWithStart cancellation {} with
  | .error (.update (.client (.interceptor "maintenance"))) => pure ()
  | _ => fail "Update-With-Start rejection used the wrong error boundary"

private def testResetCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    reset := fun _ => pure (.ok "run-reset")
  } #[recording "trace" events]
  match ← service.reset {} with
  | .ok "run-reset" => pure ()
  | _ => fail "intercepted Reset changed its new run identity"
  expect ((← events.get) == #[
      "trace:before:Temporal.ClientInterceptor.Operation.resetWorkflow",
      "trace:after:Temporal.ClientInterceptor.Operation.resetWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "Reset did not traverse the Client interceptor chain"

private def testHistoryPageCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    getHistoryPage := fun _ _ => pure (.ok {
      events := #[]
      nextPageToken := ByteArray.empty
    })
  } #[recording "trace" events]
  let cancellation ← Temporal.Cancellation.create
  expect (← service.getHistoryPage cancellation {}).isOk
    "intercepted full History page lost success"
  expect ((← events.get) == #[
      "trace:before:Temporal.ClientInterceptor.Operation.getWorkflowHistoryPage",
      "trace:after:Temporal.ClientInterceptor.Operation.getWorkflowHistoryPage:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "full History page did not traverse the Client interceptor chain"

private def testDeleteCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    delete := fun _ => pure (.ok ())
  } #[recording "trace" events]
  expect (← service.delete {}).isOk
    "intercepted Delete lost success"
  expect ((← events.get) == #[
      "trace:before:Temporal.ClientInterceptor.Operation.deleteWorkflow",
      "trace:after:Temporal.ClientInterceptor.Operation.deleteWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "Delete did not traverse the Client interceptor chain"

def run : IO Unit := do
  testNestedOrdering
  testRejectionAndOuterUnwind
  testAfterFailureIsolation
  testTypedUpdateRejections
  testResetCoverage
  testHistoryPageCoverage
  testDeleteCoverage
  IO.println "Temporal client interceptor tests passed"

end Temporal.Test.ClientInterceptor

def main : IO Unit :=
  Temporal.Test.ClientInterceptor.run
