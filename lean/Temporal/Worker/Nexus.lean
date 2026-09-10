module

public import Temporal.Proto.WorkerWire
public import Grpc.Cancellation
public import Temporal.Identifiers
public import Temporal.Logging
public import Temporal.Nexus

public section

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
abbrev Link := _root_.temporal.api.nexus.v1.Link
abbrev Payload := _root_.temporal.api.common.v1.Payload
abbrev Payloads := _root_.temporal.api.common.v1.Payloads

structure StartContext where
  envelope : Request
  request : StartRequest
  temporalNamespace : String := ""
  taskQueue : String := ""
  workerIdentity : String := ""
  /-- Worker shutdown signal when dispatched by the owned runtime. -/
  shutdown : Option Grpc.Cancellation := none
  /-- Nexus-operation-scoped structured logger, when configured. -/
  logger : Option Temporal.Logging.Logger := none

structure CancelContext where
  envelope : Request
  request : CancelRequest
  temporalNamespace : String := ""
  taskQueue : String := ""
  workerIdentity : String := ""
  /-- Worker shutdown signal when dispatched by the owned runtime. -/
  shutdown : Option Grpc.Cancellation := none
  /-- Nexus-operation-scoped structured logger, when configured. -/
  logger : Option Temporal.Logging.Logger := none

namespace StartContext

def log
    (context : StartContext)
    (level : Temporal.Logging.Level)
    (messageText : String)
    (fields : Array Temporal.Logging.Field := #[]) : IO Unit :=
  match context.logger with
  | none => pure ()
  | some logger => logger.log level messageText fields

end StartContext

namespace CancelContext

def log
    (context : CancelContext)
    (level : Temporal.Logging.Level)
    (messageText : String)
    (fields : Array Temporal.Logging.Field := #[]) : IO Unit :=
  match context.logger with
  | none => pure ()
  | some logger => logger.log level messageText fields

end CancelContext

/-- One Nexus operation handler. Cancellation is optional but explicit. -/
structure Handler where
  start : StartContext → IO (Except Failure StartResponse)
  cancel? : Option (CancelContext → IO (Except Failure CancelResponse)) := none

/-- Typed successful or operation-level unsuccessful start result. -/
inductive StartResult (Output : Type) where
  | synchronous (output : Output) (links : Array Link := #[])
  | asynchronous (operationToken : String) (links : Array Link := #[])
  /-- Application or cancellation failure returned as a successful handler response. -/
  | unsuccessful (failure : Failure)

abbrev StartHandler (Input Output : Type) :=
  Input → StartContext → IO (Except Failure (StartResult Output))

abbrev CancelHandler :=
  CancelContext → IO (Except Failure Unit)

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
  if !Temporal.Identifiers.isSafeNonBlank service ||
      !Temporal.Identifiers.isSafeNonBlank operation ||
      registry.entries.any (fun entry =>
        entry.service == service && entry.operation == operation) then
    none
  else
    some { entries := registry.entries.push { service, operation, handler } }

private def nexusHandlerFailure
    (errorType detail : String)
    (retryBehavior : _root_.temporal.api.enums.v1.NexusHandlerErrorRetryBehavior) :
    Failure := {
  «message» := detail
  source := "temporal-sdk-lean"
  failure_info := some (.nexus_handler_failure_info {
    type := errorType
    retry_behavior := retryBehavior
  })
}

private def onePayload
    (context : String) (payloads : Payloads) : Except Failure Payload :=
  if payloads.payloads.size == 1 then
    pure payloads.payloads[0]!
  else
    throw (nexusHandlerFailure "internal"
      s!"{context} encoded {payloads.payloads.size} payloads; Nexus requires exactly one"
      .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE)

/-- Register a shared typed Nexus definition with optional cancellation. -/
def registerDefinition?
    (registry : Registry)
    (definition : Temporal.Nexus.Definition Input Output)
    (start : StartHandler Input Output)
    (cancel? : Option CancelHandler := none) : Option Registry :=
  registry.register? definition.service definition.operation {
    start := fun context => do
      let inputPayloads : Payloads := {
        payloads := match context.request.payload with
          | some payload => #[payload]
          | none => #[]
      }
      let input ← match definition.inputConverter.decode inputPayloads with
        | .ok input => pure input
        | .error error => return .error (nexusHandlerFailure "bad_request"
            s!"{definition.service}/{definition.operation} payload was invalid: {repr error}"
            .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE)
      match ← start input context with
      | .error failure => pure (.error failure)
      | .ok (.asynchronous token links) =>
          if !token.isEmpty && token.toUTF8.size <= 4096 then
            pure (.ok { variant := some (.async_success {
              operation_token := token
              links
            }) })
          else
            pure (.error (nexusHandlerFailure "internal"
              "Nexus handler returned an invalid asynchronous operation token"
              .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE))
      | .ok (.unsuccessful failure) =>
          match failure.failure_info with
          | some (.application_failure_info _) | some (.canceled_failure_info _) =>
              pure (.ok { variant := some (.failure failure) })
          | _ => pure (.error (nexusHandlerFailure "internal"
              "Nexus operation failure must contain ApplicationFailureInfo or CanceledFailureInfo"
              .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE))
      | .ok (.synchronous output links) =>
          let encoded ← match definition.outputConverter.encode output with
            | .ok payloads => pure payloads
            | .error error => return .error (nexusHandlerFailure "internal"
                s!"{definition.service}/{definition.operation} result encoding failed: {repr error}"
                .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE)
          match onePayload
              s!"{definition.service}/{definition.operation} result" encoded with
          | .ok payload => pure (.ok { variant := some (.sync_success {
              payload := some payload
              links
            }) })
          | .error failure => pure (.error failure)
    cancel? := cancel?.map fun cancel context => do
      match ← cancel context with
      | .ok () => pure (.ok {})
      | .error failure => pure (.error failure)
  }

def names (registry : Registry) : Array (String × String) :=
  registry.entries.map fun entry => (entry.service, entry.operation)

/-- Transform every registered handler while preserving exact registry keys. -/
def mapHandlers (registry : Registry) (transform : Handler → Handler) : Registry := {
  entries := registry.entries.map fun entry => {
    entry with handler := transform entry.handler
  }
}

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
    (shutdown : Option Grpc.Cancellation := none)
    (temporalNamespace : String := "") (taskQueue : String := "")
    (workerIdentity : String := "")
    (logger : Option Temporal.Logging.Logger := none) :
    IO (Except DispatchError Response) := do
  match request.variant with
  | none => pure (.error .missingVariant)
  | some (.start_operation start) =>
      let some handler := registry.find? start.service start.operation
        | return .error (.unregistered start.service start.operation)
      match ← handler.start {
          envelope := request
          request := start
          temporalNamespace
          taskQueue
          workerIdentity
          shutdown
          logger := logger.map fun logger => logger.withContext .nexus {
            temporalNamespace
            taskQueue
            workerIdentity
            nexusService := start.service
            nexusOperation := start.operation
            operation := "start"
          }
        } with
      | .ok response => pure (.ok {
          variant := some (.start_operation response)
        })
      | .error failure => pure (.error (.handlerFailure failure))
  | some (.cancel_operation cancel) =>
      let some handler := registry.find? cancel.service cancel.operation
        | return .error (.unregistered cancel.service cancel.operation)
      let some cancelHandler := handler.cancel?
        | return .error (.cancellationUnsupported cancel.service cancel.operation)
      match ← cancelHandler {
          envelope := request
          request := cancel
          temporalNamespace
          taskQueue
          workerIdentity
          shutdown
          logger := logger.map fun logger => logger.withContext .nexus {
            temporalNamespace
            taskQueue
            workerIdentity
            nexusService := cancel.service
            nexusOperation := cancel.operation
            operation := "cancel"
          }
        } with
      | .ok response => pure (.ok {
          variant := some (.cancel_operation response)
        })
      | .error failure => pure (.error (.handlerFailure failure))

end Temporal.Worker.Nexus
