module

public import Grpc.Cancellation
public import Temporal.Api.Nexusservices.Workerservice.V1.request_response
public import Temporal.Api.Worker.V1.message
public import Std.Sync.Mutex

public section

/-!
# Inbound Worker Command routing

The server addresses a running Activity by its opaque task token. This module
owns the process-shared token registry used by the Worker Command poller. A
registration remains live for exactly the supervised Activity lifetime, and
cancel/unregister races are resolved under one mutex before cancellation is
published outside it.
-/

namespace Temporal.Worker.WorkerCommands

abbrev Command := _root_.temporal.api.worker.v1.WorkerCommand
abbrev CommandResult := _root_.temporal.api.worker.v1.WorkerCommandResult
abbrev ExecuteRequest :=
  _root_.temporal.api.nexusservices.workerservice.v1.ExecuteCommandsRequest
abbrev ExecuteResponse :=
  _root_.temporal.api.nexusservices.workerservice.v1.ExecuteCommandsResponse

inductive RegistrationError where
  | emptyTaskToken
  | duplicateTaskToken
deriving BEq, Repr

private structure Entry where
  id : Nat
  taskToken : ByteArray
  cancellation : Grpc.Cancellation

private structure State where
  nextId : Nat := 1
  entries : List Entry := []

structure Registry where
  private mk ::
  private state : Std.Mutex State

structure Registration where
  private mk ::
  private registry : Registry
  private id : Nat

namespace Registry

def create : IO Registry := do
  pure (.mk (← Std.Mutex.new {}))

private def tokenRegistered (entries : List Entry) (taskToken : ByteArray) : Bool :=
  entries.any fun entry => entry.taskToken == taskToken

private def cancellationFor?
    (entries : List Entry) (taskToken : ByteArray) : Option Grpc.Cancellation :=
  match entries with
  | [] => none
  | entry :: rest =>
      if entry.taskToken == taskToken then some entry.cancellation
      else cancellationFor? rest taskToken

/--
Publish one exact Activity cancellation capability. Duplicate task tokens are
rejected rather than made ambiguous across concurrently running Workers.
-/
def register
    (registry : Registry)
    (taskToken : ByteArray)
    (cancellation : Grpc.Cancellation) :
    IO (Except RegistrationError Registration) :=
  registry.state.atomically do
    if taskToken.isEmpty then
      return .error .emptyTaskToken
    let state ← get
    if tokenRegistered state.entries taskToken then
      return .error .duplicateTaskToken
    let id := state.nextId
    set ({
      nextId := id + 1
      entries := ({ id, taskToken, cancellation } : Entry) :: state.entries
    } : State)
    pure (.ok (.mk registry id))

/--
Cancel the Activity currently owning `taskToken`. A missing or already
completed Activity is the protocol-defined successful no-op.
-/
def cancel (registry : Registry) (taskToken : ByteArray) : IO Bool := do
  let cancellation? ← registry.state.atomically do
    pure (cancellationFor? (← get).entries taskToken)
  match cancellation? with
  | none => pure false
  | some cancellation =>
      cancellation.cancel
      pure true

def size (registry : Registry) : IO Nat :=
  registry.state.atomically do
    pure (← get).entries.length

/-- Execute one canonical command batch, preserving request order and size. -/
def execute (registry : Registry) (request : ExecuteRequest) : IO ExecuteResponse := do
  let mut results := #[]
  for command in request.commands do
    let result : CommandResult ← match command.type with
      | some (.cancel_activity cancelActivity) =>
          discard <| registry.cancel cancelActivity.task_token
          pure { type := some (.cancel_activity {}) }
      | none => pure {}
    results := results.push result
  pure { results }

end Registry

namespace Registration

/-- Remove exactly this registration; repeated removal is harmless. -/
def unregister (registration : Registration) : IO Unit :=
  registration.registry.state.atomically do
    let state ← get
    set { state with
      entries := state.entries.filter fun entry => entry.id != registration.id
    }

end Registration

end Temporal.Worker.WorkerCommands
