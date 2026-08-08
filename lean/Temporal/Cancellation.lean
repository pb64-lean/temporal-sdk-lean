import Std.Async
import Std.Sync.CancellationToken

/-!
# Bounded cancellation utilities

This module contains the transport-independent cancellation owner used by SDK
RPC calls, pollers, and supervisors.  Keeping it separate from the gRPC call
adapter lets platform-local Lake targets depend on the exact same capability
without pulling protocol modules into the developer build.

It also provides `Temporal.Cancellation.safeTokenCancel`, a callback-safe
cancellation for raw `Std.CancellationToken` values on the pinned toolchain:
the stock `CancellationToken.cancel` resolves selector consumers while holding
the token-state mutex, so a synchronous `Selectable.one` completion can
re-enter that same non-recursive mutex through the winning selector's
unregister hook.  Both operations here commit the sticky cancellation
transition and extract all consumers under the mutex, then resolve them only
after the mutex has been released.
-/

namespace Temporal

open Std.Async

/--
An idempotent external cancellation signal.  The gRPC call owner observes its
selector in the same race as the local deadline and then joins the exact call
before returning.
-/
structure Cancellation where
  private mk ::
  private token : Std.CancellationToken
  private identity : IO.Ref Unit

namespace Cancellation

def create : IO Cancellation := do
  pure (.mk (← Std.CancellationToken.new) (← IO.mkRef ()))

private partial def resolveConsumers
    (remaining : Std.Queue Std.CancellationToken.Consumer) : BaseIO Unit := do
  match remaining.dequeue? with
  | none => pure ()
  | some (consumer, rest) =>
      let _ ← consumer.resolve
      resolveConsumers rest

/--
Publish cancellation under the token mutex, then wake consumers only after the
mutex has been released.  The pinned Std implementation resolves consumers
inside `state.atomically`; a selector winner may synchronously run its
`unregisterFn`, which takes the same non-reentrant mutex.
-/
def cancel (cancellation : Cancellation) : BaseIO Unit := do
  let pending ← cancellation.token.state.atomically do
    let state ← get
    if state.reason.isSome then
      pure none
    else
      set { state with reason := some .cancel, consumers := ∅ }
      pure (some state.consumers)
  match pending with
  | none => pure ()
  | some consumers => resolveConsumers consumers

def isCancelled (cancellation : Cancellation) : IO Bool :=
  cancellation.token.isCancelled

/-- Capability identity without exposing or rendering the underlying signal. -/
def same (left right : Cancellation) : BaseIO Bool :=
  left.identity.ptrEq right.identity

/--
Run one trusted ownership transition while holding the token state lock, but
only if cancellation has not yet linearized. Callers must not recursively
cancel this token from `action`.
-/
def linearizeIfActive
    (cancellation : Cancellation)
    (action : IO α) : IO (Option α) :=
  cancellation.token.state.atomically do
    if (← get).reason.isSome then
      pure none
    else
      some <$> action

def wait (cancellation : Cancellation) : IO Unit := do
  let waiter ← cancellation.token.wait
  waiter.block

/-- Selector projection used only by exact call-owner races. -/
def selector (cancellation : Cancellation) : Selector Unit := {
  tryFn := do
    if ← cancellation.isCancelled then
      pure (some ())
    else
      pure none
  registerFn := fun waiter => do
    let resolveNow ← cancellation.token.state.atomically do
      let state ← get
      if state.reason.isSome then
        pure true
      else
        set { state with
          consumers := state.consumers.enqueue (.select waiter)
        }
        pure false
    if resolveNow then
      let _ ← (Std.CancellationToken.Consumer.select waiter).resolve
      pure ()
    else
      pure ()
  unregisterFn := do
    cancellation.token.state.atomically do
      let state ← get
      let consumers ← state.consumers.filterM fun
        | .normal _ => pure true
        | .select waiter => do
            pure !(← waiter.checkFinished)
      set { state with consumers }
}

namespace TestSupport

/-- Number of registered waiters; exposed only for bounded-retention tests. -/
def registeredWaiters (cancellation : Cancellation) : BaseIO Nat :=
  cancellation.token.state.atomically do
    let state ← get
    pure (state.consumers.eList.length + state.consumers.dList.length)

end TestSupport

/--
Commit the sticky cancellation transition on a raw standard-library token and
wake its consumers only after the token mutex has been released.  `true` means
this caller performed the one transition.
-/
def safeTokenCancel
    (token : Std.CancellationToken)
    (reason : Std.CancellationReason := .cancel) : BaseIO Bool := do
  let consumers? ← token.state.atomically do
    let state ← get
    if state.reason.isSome then
      pure none
    else
      set { state with reason := some reason, consumers := ∅ }
      pure (some state.consumers.toArray)
  match consumers? with
  | none => pure false
  | some consumers =>
      for consumer in consumers do
        discard <| consumer.resolve
      pure true

end Cancellation

end Temporal
