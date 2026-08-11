import Temporal.Worker.Nexus

namespace Temporal.Test.NexusWorker

open Temporal.Worker.Nexus

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => {
    payloads := #[Temporal.Payloads.stringPayload value]
  }
  decode := fun payloads => do
    if payloads.payloads.size != 1 then
      throw (.payloadCount "Nexus string" 1 payloads.payloads.size)
    Temporal.Payloads.stringAt payloads.payloads 0 "Nexus string"
}

private def definition : Temporal.Nexus.Definition String String := {
  service := "payments"
  operation := "typed-charge"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def fail (detail : String) : IO α := throw (IO.userError detail)
private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def handler (starts cancels : IO.Ref Nat) : Handler := {
  start := fun context => do
    starts.modify (· + 1)
    if context.envelope.endpoint != "endpoint-a" ||
        context.request.request_id != "request-a" ||
        context.temporalNamespace != "default" ||
        context.taskQueue != "nexus-queue" ||
        context.workerIdentity != "worker-a" then
      return .error { «message» := "lost start envelope" }
    pure (.ok {
      variant := some (.async_success {
        operation_token := "operation-token"
      })
    })
  cancel? := some fun context => do
    cancels.modify (· + 1)
    if context.request.operation_token != "operation-token" ||
        context.temporalNamespace != "default" ||
        context.taskQueue != "nexus-queue" ||
        context.workerIdentity != "worker-a" then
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
  } (temporalNamespace := "default") (taskQueue := "nexus-queue")
    (workerIdentity := "worker-a")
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
  } (temporalNamespace := "default") (taskQueue := "nexus-queue")
    (workerIdentity := "worker-a")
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

private def testTypedDefinition : IO Unit := do
  let canceled ← IO.mkRef false
  let some registry := Registry.empty.registerDefinition? definition
      (fun input context => do
        expect (input == "invoice-1" && context.envelope.endpoint == "endpoint-a")
          "typed Nexus start lost converted input or context"
        pure (.ok (.synchronous "receipt-1")))
      (some fun context => do
        canceled.set true
        expect (context.request.operation_token == "operation-token")
          "typed Nexus cancellation lost its operation token"
        pure (.ok ()))
    | fail "typed Nexus definition registration failed"
  let started ← dispatch registry {
    endpoint := "endpoint-a"
    variant := some (.start_operation {
      service := definition.service
      operation := definition.operation
      payload := some (Temporal.Payloads.stringPayload "invoice-1")
    })
  }
  match started with
  | .ok response => match response.variant with
    | some (.start_operation start) => match start.variant with
      | some (.sync_success sync) =>
          let some payload := sync.payload
            | fail "typed Nexus synchronous result omitted its payload"
          match Temporal.Payloads.stringAt #[payload] 0 "result" with
          | .ok "receipt-1" => pure ()
          | _ => fail "typed Nexus synchronous result changed during encoding"
      | _ => fail "typed Nexus start returned the wrong operation variant"
    | _ => fail "typed Nexus start returned the wrong response variant"
  | .error _ => fail "typed Nexus start dispatch failed"
  match ← dispatch registry {
      variant := some (.cancel_operation {
        service := definition.service
        operation := definition.operation
        operation_token := "operation-token"
      })
    } with
  | .ok _ => pure ()
  | .error _ => fail "typed Nexus cancellation dispatch failed"
  expect (← canceled.get) "typed Nexus cancellation handler was not called"
  match ← dispatch registry {
      variant := some (.start_operation {
        service := definition.service
        operation := definition.operation
      })
    } with
  | .error (.handlerFailure failure) => match failure.failure_info with
    | some (.nexus_handler_failure_info info) =>
        expect (info.type == "bad_request" && info.retry_behavior ==
            .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE)
          "typed Nexus malformed input has incorrect retry metadata"
    | _ => fail "typed Nexus malformed input omitted handler metadata"
  | _ => fail "typed Nexus malformed input was accepted"

private def testTypedAsyncAndOperationFailure : IO Unit := do
  let some asyncRegistry := Registry.empty.registerDefinition? definition
      (fun _ _ => pure (.ok (.asynchronous "operation-token")))
    | fail "typed async Nexus registration failed"
  match ← dispatch asyncRegistry {
      variant := some (.start_operation {
        service := definition.service
        operation := definition.operation
        payload := some (Temporal.Payloads.stringPayload "input")
      })
    } with
  | .ok response => match response.variant with
    | some (.start_operation start) => match start.variant with
      | some (.async_success async) =>
          expect (async.operation_token == "operation-token")
            "typed Nexus async token changed"
      | _ => fail "typed Nexus async result changed variants"
    | _ => fail "typed Nexus async response changed variants"
  | .error _ => fail "typed Nexus async dispatch failed"
  let some invalidAsyncRegistry := Registry.empty.registerDefinition? definition
      (fun _ _ => pure (.ok (.asynchronous "")))
    | fail "invalid-token Nexus registration failed"
  match ← dispatch invalidAsyncRegistry {
      variant := some (.start_operation {
        service := definition.service
        operation := definition.operation
        payload := some (Temporal.Payloads.stringPayload "input")
      })
    } with
  | .error (.handlerFailure failure) => match failure.failure_info with
    | some (.nexus_handler_failure_info info) =>
        expect (info.type == "internal" && info.retry_behavior ==
            .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE)
          "invalid typed Nexus async token has incorrect retry metadata"
    | _ => fail "invalid typed Nexus async token omitted handler metadata"
  | _ => fail "invalid typed Nexus async token was accepted"
  let operationFailure : Failure := {
    «message» := "card declined"
    failure_info := some (.application_failure_info { type := "Declined" })
  }
  let some failedRegistry := Registry.empty.registerDefinition? definition
      (fun _ _ => pure (.ok (.unsuccessful operationFailure)))
    | fail "typed failed Nexus registration failed"
  match ← dispatch failedRegistry {
      variant := some (.start_operation {
        service := definition.service
        operation := definition.operation
        payload := some (Temporal.Payloads.stringPayload "input")
      })
    } with
  | .ok response => match response.variant with
    | some (.start_operation start) => match start.variant with
      | some (.failure failure) =>
          expect (failure.«message» == "card declined")
            "typed Nexus operation failure changed"
      | _ => fail "typed Nexus operation failure became a handler failure"
    | _ => fail "typed Nexus operation failure changed response variants"
  | .error _ => fail "typed Nexus operation failure escaped response settlement"

def main : IO Unit := do
  testDispatch
  testDispatchErrors
  testTypedDefinition
  testTypedAsyncAndOperationFailure
  IO.println "nexus worker tests passed"

end Temporal.Test.NexusWorker

def main : IO Unit := Temporal.Test.NexusWorker.main
