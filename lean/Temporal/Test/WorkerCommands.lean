import Temporal.Worker.WorkerCommands

namespace Temporal.Test.WorkerCommands

open Temporal.Worker.WorkerCommands

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def token (value : String) : ByteArray := value.toUTF8

private def testRegisterCancelAndUnregister : IO Unit := do
  let registry ← Registry.create
  let cancellation ← Temporal.Cancellation.create
  let registration ← match ← registry.register (token "task-1") cancellation with
    | .ok registration => pure registration
    | .error error => fail s!"registration failed: {repr error}"
  expect ((← registry.size) == 1) "registration was not retained"
  expect (← registry.cancel (token "task-1"))
    "a registered task token was not claimed"
  expect (← cancellation.isCancelled)
    "a claimed task token did not publish cancellation"
  registration.unregister
  expect ((← registry.size) == 0) "unregister retained the task token"
  expect (!(← registry.cancel (token "task-1")))
    "a completed task token was not a successful no-op"
  registration.unregister
  expect ((← registry.size) == 0) "repeated unregister changed state"

private def testRejectsInvalidRegistrations : IO Unit := do
  let registry ← Registry.create
  let first ← Temporal.Cancellation.create
  let duplicate ← Temporal.Cancellation.create
  match ← registry.register ByteArray.empty first with
  | .error .emptyTaskToken => pure ()
  | .error error => fail s!"empty task token changed error: {repr error}"
  | .ok _ => fail "empty task token was accepted"
  let registration ← match ← registry.register (token "same") first with
    | .ok registration => pure registration
    | .error error => fail s!"first registration failed: {repr error}"
  match ← registry.register (token "same") duplicate with
  | .error .duplicateTaskToken => pure ()
  | .error error => fail s!"duplicate task token changed error: {repr error}"
  | .ok _ => fail "duplicate task token was accepted"
  expect (!(← duplicate.isCancelled))
    "duplicate rejection canceled the rejected capability"
  registration.unregister
  match ← registry.register (token "same") duplicate with
  | .ok replacement => replacement.unregister
  | .error error => fail s!"completed task token could not be reused: {repr error}"

private def testCanonicalBatchExecutionPreservesOrder : IO Unit := do
  let registry ← Registry.create
  let first ← Temporal.Cancellation.create
  let untouched ← Temporal.Cancellation.create
  let firstRegistration ← match ← registry.register (token "first") first with
    | .ok registration => pure registration
    | .error error => fail s!"batch registration failed: {repr error}"
  let untouchedRegistration ←
    match ← registry.register (token "untouched") untouched with
    | .ok registration => pure registration
    | .error error => fail s!"batch peer registration failed: {repr error}"
  let request : ExecuteRequest := { commands := #[
    { type := some (.cancel_activity { task_token := token "first" }) },
    {},
    { type := some (.cancel_activity { task_token := token "missing" }) }
  ] }
  let response ← registry.execute request
  expect (response.results.size == request.commands.size)
    "the canonical command response was not one-for-one"
  match response.results[0]!.type, response.results[1]!.type,
      response.results[2]!.type with
  | some (.cancel_activity _), none, some (.cancel_activity _) => pure ()
  | _, _, _ => fail "the canonical command result order changed"
  expect (← first.isCancelled)
    "the canonical cancel command did not reach its task token"
  expect (!(← untouched.isCancelled))
    "the canonical cancel command reached a different task token"
  firstRegistration.unregister
  untouchedRegistration.unregister

def run : IO Unit := do
  testRegisterCancelAndUnregister
  testRejectsInvalidRegistrations
  testCanonicalBatchExecutionPreservesOrder
  IO.println "Temporal Worker Command registry tests passed"

end Temporal.Test.WorkerCommands

def main : IO Unit :=
  Temporal.Test.WorkerCommands.run
