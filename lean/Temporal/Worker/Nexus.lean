import Temporal.Proto.WorkerWire
import Temporal.Cancellation

/-!
# Nexus Worker dispatch

Low-level, schema-preserving dispatch for canonical Nexus Worker requests.
Applications register service/operation pairs; handlers receive the complete
request envelope alongside its typed variant and return canonical API values.
-/

namespace Temporal.Worker.Nexus

abbrev Request := _root_.temporal.api.nexus.v1.Request
abbrev Response := _root_.temporal.api.nexus.v1.Response
abbrev StartRequest := _root_.temporal.api.nexus.v1.StartOperationRequest
abbrev StartResponse := _root_.temporal.api.nexus.v1.StartOperationResponse
abbrev CancelRequest := _root_.temporal.api.nexus.v1.CancelOperationRequest
abbrev CancelResponse := _root_.temporal.api.nexus.v1.CancelOperationResponse
abbrev Failure := _root_.temporal.api.failure.v1.Failure

structure StartContext where
  envelope : Request
  request : StartRequest
  /-- Worker shutdown signal when dispatched by the owned runtime. -/
  shutdown : Option Temporal.Cancellation := none

structure CancelContext where
  envelope : Request
  request : CancelRequest
  /-- Worker shutdown signal when dispatched by the owned runtime. -/
  shutdown : Option Temporal.Cancellation := none

/-- One Nexus operation handler. Cancellation is optional but explicit. -/
structure Handler where
  start : StartContext → IO (Except Failure StartResponse)
  cancel? : Option (CancelContext → IO (Except Failure CancelResponse)) := none

private structure Entry where
  service : String
  operation : String
  handler : Handler

/-- Closed registry keyed by the Nexus protocol's service/operation pair. -/
structure Registry where
  private entries : Array Entry := #[]

namespace Registry

def empty : Registry := {}

def register?
    (registry : Registry) (service operation : String)
    (handler : Handler) : Option Registry :=
  if service.isEmpty || operation.isEmpty ||
      registry.entries.any (fun entry =>
        entry.service == service && entry.operation == operation) then
    none
  else
    some { entries := registry.entries.push { service, operation, handler } }

def names (registry : Registry) : Array (String × String) :=
  registry.entries.map fun entry => (entry.service, entry.operation)

private def find?
    (registry : Registry) (service operation : String) : Option Handler :=
  registry.entries.findSome? fun entry =>
    if entry.service == service && entry.operation == operation then
      some entry.handler
    else
      none

end Registry

inductive DispatchError where
  | missingVariant
  | unregistered (service operation : String)
  | cancellationUnsupported (service operation : String)
  | handlerFailure (failure : Failure)

/-- Route one canonical request and construct its correlated response variant. -/
def dispatch
    (registry : Registry) (request : Request)
    (shutdown : Option Temporal.Cancellation := none) :
    IO (Except DispatchError Response) := do
  match request.variant with
  | none => pure (.error .missingVariant)
  | some (.start_operation start) =>
      let some handler := registry.find? start.service start.operation
        | return .error (.unregistered start.service start.operation)
      match ← handler.start { envelope := request, request := start, shutdown } with
      | .ok response => pure (.ok {
          variant := some (.start_operation response)
        })
      | .error failure => pure (.error (.handlerFailure failure))
  | some (.cancel_operation cancel) =>
      let some handler := registry.find? cancel.service cancel.operation
        | return .error (.unregistered cancel.service cancel.operation)
      let some cancelHandler := handler.cancel?
        | return .error (.cancellationUnsupported cancel.service cancel.operation)
      match ← cancelHandler { envelope := request, request := cancel, shutdown } with
      | .ok response => pure (.ok {
          variant := some (.cancel_operation response)
        })
      | .error failure => pure (.error (.handlerFailure failure))

end Temporal.Worker.Nexus
