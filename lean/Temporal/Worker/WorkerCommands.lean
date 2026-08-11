import Temporal.Cancellation
import Std.Sync.Mutex

/-!
# Inbound Worker Command routing

The server addresses a running Activity by its opaque task token. This module
owns the process-shared token registry used by the Worker Command poller. A
registration remains live for exactly the supervised Activity lifetime, and
cancel/unregister races are resolved under one mutex before cancellation is
published outside it.
-/

namespace Temporal.Worker.WorkerCommands

inductive RegistrationError where
  | emptyTaskToken
  | duplicateTaskToken
deriving BEq, Repr

private structure Entry where
  id : Nat
  taskToken : ByteArray
  cancellation : Temporal.Cancellation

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
    (entries : List Entry) (taskToken : ByteArray) : Option Temporal.Cancellation :=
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
    (cancellation : Temporal.Cancellation) :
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
