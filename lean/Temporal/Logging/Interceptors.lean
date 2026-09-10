module

public import Temporal.Logging
public import Temporal.Client.Interceptor
public import Temporal.Worker.Interceptor

public section

/-!
# Logging interceptor adapters

These adapters cover complete Client RPC and Worker execution capabilities.
Execution-specific Activity, Workflow, and Nexus identities are supplied by
their runtime contexts; interceptor metadata describes the enclosing Client or
Worker and the operation family.
-/

namespace Temporal.Logging.Logger

private def operationMetadata (name : String) : Metadata := {
  operation := name
}

/-- Log the start and outcome of every high-level Client operation. -/
def clientInterceptor (logger : Logger) : Temporal.ClientInterceptor.Interceptor := {
  before := fun operation => do
    let logger := logger.withContext .client
      (operationMetadata s!"{repr operation}")
    logger.debug "Temporal Client operation started"
    pure (.ok ())
  after := fun operation outcome => do
    let logger := logger.withContext .client
      (operationMetadata s!"{repr operation}")
    match outcome with
    | .succeeded => logger.debug "Temporal Client operation completed"
    | .failed => logger.error "Temporal Client operation failed"
}

/-- Log the start and outcome of every intercepted Worker user-code path. -/
def workerInterceptor (logger : Logger) : Temporal.Worker.Interceptor.Interceptor := {
  before := fun operation => do
    let logger := logger.withContext .worker
      (operationMetadata s!"{repr operation}")
    logger.debug "Temporal Worker operation started"
    pure (.ok ())
  after := fun operation outcome => do
    let logger := logger.withContext .worker
      (operationMetadata s!"{repr operation}")
    match outcome with
    | .succeeded => logger.debug "Temporal Worker operation completed"
    | .failed => logger.error "Temporal Worker operation failed"
}

end Temporal.Logging.Logger
