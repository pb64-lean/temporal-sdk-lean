module

public import Temporal.Proto.Wire

public section

/-!
# Structured SDK logging

Logging is observational. A sink exception is isolated from the operation
which produced the event, and log records are deliberately distinct from
Workflow commands and protocol messages.
-/

namespace Temporal.Logging

abbrev Timestamp := _root_.google.protobuf.Timestamp

private instance : BEq Timestamp where
  beq left right := left.seconds == right.seconds && left.nanos == right.nanos

private instance : Repr Timestamp where
  reprPrec value _ := Std.Format.text
    s!"Timestamp({value.seconds}s,{value.nanos}ns)"

/-- Severity ordered from the most verbose diagnostic to a terminal error. -/
inductive Level where
  | trace
  | debug
  | info
  | warn
  | error
deriving BEq, DecidableEq, Inhabited, Repr

namespace Level

private def rank : Level → Nat
  | .trace => 0
  | .debug => 1
  | .info => 2
  | .warn => 3
  | .error => 4

/-- Whether `actual` passes the configured minimum severity. -/
def enabled (minimum actual : Level) : Bool :=
  minimum.rank <= actual.rank

end Level

/-- SDK surface which produced one record. -/
inductive Source where
  | sdk
  | client
  | worker
  | workflow
  | activity
  | nexus
deriving BEq, DecidableEq, Inhabited, Repr

/-- One caller-defined structured field. -/
structure Field where
  key : String
  value : String
deriving BEq, DecidableEq, Inhabited, Repr

/--
Canonical execution identity attached when it is available. Empty strings and
zero attempts mean that the corresponding value is unknown on this surface.
-/
structure Metadata where
  temporalNamespace : String := ""
  taskQueue : String := ""
  workerIdentity : String := ""
  workflowId : String := ""
  runId : String := ""
  workflowType : String := ""
  workflowAttempt : Nat := 0
  workflowTaskAttempt : Nat := 0
  activityId : String := ""
  activityType : String := ""
  activityRunId : String := ""
  activityAttempt : Nat := 0
  nexusService : String := ""
  nexusOperation : String := ""
  operation : String := ""
  updateId : String := ""
  updateName : String := ""
deriving BEq, DecidableEq, Inhabited, Repr

namespace Metadata

private def prefer (specific fallback : String) : String :=
  if specific.isEmpty then fallback else specific

private def preferNat (specific fallback : Nat) : Nat :=
  if specific == 0 then fallback else specific

/-- Fill absent event metadata from the logger's enclosing context. -/
def merge (fallback specific : Metadata) : Metadata := {
  temporalNamespace := prefer specific.temporalNamespace fallback.temporalNamespace
  taskQueue := prefer specific.taskQueue fallback.taskQueue
  workerIdentity := prefer specific.workerIdentity fallback.workerIdentity
  workflowId := prefer specific.workflowId fallback.workflowId
  runId := prefer specific.runId fallback.runId
  workflowType := prefer specific.workflowType fallback.workflowType
  workflowAttempt := preferNat specific.workflowAttempt fallback.workflowAttempt
  workflowTaskAttempt :=
    preferNat specific.workflowTaskAttempt fallback.workflowTaskAttempt
  activityId := prefer specific.activityId fallback.activityId
  activityType := prefer specific.activityType fallback.activityType
  activityRunId := prefer specific.activityRunId fallback.activityRunId
  activityAttempt := preferNat specific.activityAttempt fallback.activityAttempt
  nexusService := prefer specific.nexusService fallback.nexusService
  nexusOperation := prefer specific.nexusOperation fallback.nexusOperation
  operation := prefer specific.operation fallback.operation
  updateId := prefer specific.updateId fallback.updateId
  updateName := prefer specific.updateName fallback.updateName
}

end Metadata

/-- One immutable structured log record. -/
structure Event where
  level : Level
  source : Source
  «message» : String
  fields : Array Field := #[]
  metadata : Metadata := {}
  /-- Deterministic Workflow time; absent on ordinary host-side operations. -/
  timestamp : Option Timestamp := none
  /-- Diagnostic provenance only; application decisions must not branch on it. -/
  replaying : Bool := false
deriving BEq, Inhabited, Repr

/-- External destination for structured records. -/
structure Sink where
  emit : Event → IO Unit

namespace Sink

/-- Emit without allowing an observer failure to affect SDK behavior. -/
def safeEmit (sink : Sink) (event : Event) : IO Unit :=
  try sink.emit event catch _ => pure ()

end Sink

/-- A sink with stable severity, identity, and field context. -/
structure Logger where
  sink : Sink
  minimumLevel : Level := .info
  source : Source := .sdk
  metadata : Metadata := {}
  fields : Array Field := #[]

namespace Logger

/-- Refine a logger for one SDK surface or execution context. -/
def withContext
    (logger : Logger)
    (source : Source := logger.source)
    (metadata : Metadata := {})
    (fields : Array Field := #[]) : Logger := {
  logger with
  source
  metadata := logger.metadata.merge metadata
  fields := logger.fields ++ fields
}

/-- Emit a preconstructed event after context enrichment and severity filtering. -/
def emitEvent (logger : Logger) (event : Event) : IO Unit := do
  unless logger.minimumLevel.enabled event.level do return
  logger.sink.safeEmit {
    event with
    fields := logger.fields ++ event.fields
    metadata := logger.metadata.merge event.metadata
  }

/-- Emit one host-side structured event. Sink failures are always isolated. -/
def log
    (logger : Logger)
    (level : Level)
    (messageText : String)
    (fields : Array Field := #[])
    (timestamp : Option Timestamp := none) : IO Unit :=
  logger.emitEvent {
    level
    source := logger.source
    «message» := messageText
    fields
    metadata := logger.metadata
    timestamp
  }

def trace (logger : Logger) (messageText : String) (fields : Array Field := #[]) :
    IO Unit := logger.log .trace messageText fields

def debug (logger : Logger) (messageText : String) (fields : Array Field := #[]) :
    IO Unit := logger.log .debug messageText fields

def info (logger : Logger) (messageText : String) (fields : Array Field := #[]) :
    IO Unit := logger.log .info messageText fields

def warn (logger : Logger) (messageText : String) (fields : Array Field := #[]) :
    IO Unit := logger.log .warn messageText fields

def error (logger : Logger) (messageText : String) (fields : Array Field := #[]) :
    IO Unit := logger.log .error messageText fields

end Logger

end Temporal.Logging
