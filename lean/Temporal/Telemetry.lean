module

public import Temporal.Client.Interceptor
public import Temporal.Worker.Interceptor

public section

/-!
# Structured SDK telemetry

Client RPCs and Worker user-code execution share one event envelope while
retaining their typed operation vocabularies. Sinks are observational: an
exception cannot reject an operation or replace its established outcome.
Deterministic Workflow instrumentation remains in the pure Workflow
interceptor chain, where replay cannot perform an external side effect.
-/

namespace Temporal.Telemetry

inductive Operation where
  | client (operation : Temporal.ClientInterceptor.Operation)
  | worker (operation : Temporal.Worker.Interceptor.Operation)
deriving BEq, DecidableEq, Repr

inductive Phase where
  | started
  | completed
deriving BEq, DecidableEq, Repr

inductive Outcome where
  | succeeded
  | failed
deriving BEq, DecidableEq, Repr

structure Event where
  operation : Operation
  phase : Phase
  outcome : Option Outcome := none
deriving BEq, DecidableEq, Repr

/-- Destination for structured telemetry events. -/
structure Sink where
  emit : Event → IO Unit

namespace Sink

private def safeEmit (sink : Sink) (event : Event) : IO Unit :=
  try sink.emit event catch _ => pure ()

private def clientOutcome : Temporal.ClientInterceptor.Outcome → Outcome
  | .succeeded => .succeeded
  | .failed => .failed

private def workerOutcome : Temporal.Worker.Interceptor.Outcome → Outcome
  | .succeeded => .succeeded
  | .failed => .failed

/-- Adapt this sink to the complete high-level Client RPC capability. -/
def clientInterceptor (sink : Sink) : Temporal.ClientInterceptor.Interceptor := {
  before := fun operation => do
    sink.safeEmit { operation := .client operation, phase := .started }
    pure (.ok ())
  after := fun operation outcome =>
    sink.safeEmit {
      operation := .client operation
      phase := .completed
      outcome := some (clientOutcome outcome)
    }
}

/-- Adapt this sink to non-sticky, retained, Query, and Activity Worker paths. -/
def workerInterceptor (sink : Sink) : Temporal.Worker.Interceptor.Interceptor := {
  before := fun operation => do
    sink.safeEmit { operation := .worker operation, phase := .started }
    pure (.ok ())
  after := fun operation outcome =>
    sink.safeEmit {
      operation := .worker operation
      phase := .completed
      outcome := some (workerOutcome outcome)
    }
}

end Sink

end Temporal.Telemetry
