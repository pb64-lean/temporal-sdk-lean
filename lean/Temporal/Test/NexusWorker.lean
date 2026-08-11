import Temporal.Worker.Nexus

namespace Temporal.Test.NexusWorker

open Temporal.Worker.Nexus

private def fail (detail : String) : IO α := throw (IO.userError detail)
private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def handler (starts cancels : IO.Ref Nat) : Handler := {
  start := fun context => do
    starts.modify (· + 1)
    if context.envelope.endpoint != "endpoint-a" ||
        context.request.request_id != "request-a" then
      return .error { «message» := "lost start envelope" }
    pure (.ok {
      variant := some (.async_success {
        operation_token := "operation-token"
      })
    })
  cancel? := some fun context => do
    cancels.modify (· + 1)
    if context.request.operation_token != "operation-token" then
      return .error { «message» := "lost cancellation token" }
    pure (.ok {})
}

private def testDispatch : IO Unit := do
  let starts ← IO.mkRef 0
  let cancels ← IO.mkRef 0
  let some registry := Registry.empty.register? "payments" "charge"
      (handler starts cancels)
    | fail "valid Nexus registration was rejected"
  expect ((registry.register? "payments" "charge" (handler starts cancels)).isNone)
    "duplicate Nexus registration was accepted"
  expect ((Registry.empty.register? "" "charge" (handler starts cancels)).isNone)
    "empty Nexus service was accepted"

  let startResult ← dispatch registry {
    endpoint := "endpoint-a"
    variant := some (.start_operation {
      service := "payments"
      operation := "charge"
      request_id := "request-a"
    })
  }
  match startResult with
  | .ok response => match response.variant with
    | some (.start_operation start) => match start.variant with
      | some (.async_success async) =>
          expect (async.operation_token == "operation-token")
            "Nexus async operation token changed"
      | _ => fail "Nexus start response variant changed"
    | _ => fail "Nexus response did not correlate to its start request"
  | .error _ => fail "registered Nexus start failed"

  let cancelResult ← dispatch registry {
    variant := some (.cancel_operation {
      service := "payments"
      operation := "charge"
      operation_token := "operation-token"
    })
  }
  match cancelResult with
  | .ok response => match response.variant with
    | some (.cancel_operation _) => pure ()
    | _ => fail "Nexus response did not correlate to its cancel request"
  | .error _ => fail "registered Nexus cancellation failed"
  expect ((← starts.get) == 1 && (← cancels.get) == 1)
    "Nexus handler invocation count changed"

private def testDispatchErrors : IO Unit := do
  match ← dispatch Registry.empty {} with
  | .error .missingVariant => pure ()
  | _ => fail "missing Nexus request variant was accepted"
  match ← dispatch Registry.empty {
      variant := some (.start_operation {
        service := "missing", operation := "operation"
      })
    } with
  | .error (.unregistered "missing" "operation") => pure ()
  | _ => fail "unregistered Nexus operation was not identified"
  let some registry := Registry.empty.register? "svc" "op" {
      start := fun _ => pure (.error { «message» := "handler failed" })
    }
    | fail "failure handler registration failed"
  match ← dispatch registry {
      variant := some (.start_operation { service := "svc", operation := "op" })
    } with
  | .error (.handlerFailure failure) =>
      expect (failure.«message» == "handler failed")
        "canonical Nexus handler failure changed"
  | _ => fail "Nexus handler failure was not preserved"
  match ← dispatch registry {
      variant := some (.cancel_operation { service := "svc", operation := "op" })
    } with
  | .error (.cancellationUnsupported "svc" "op") => pure ()
  | _ => fail "unsupported Nexus cancellation was not identified"

def main : IO Unit := do
  testDispatch
  testDispatchErrors
  IO.println "nexus worker tests passed"

end Temporal.Test.NexusWorker

def main : IO Unit := Temporal.Test.NexusWorker.main
