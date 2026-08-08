import Temporal.Worker.Connection

/-!
# Connection version-boundary tests

Each acquisition must mint a fresh task-queue suffix and worker identity: an
abandoned process's queue is evidence only, and a later process must never
poll command histories scheduled for a crashed process's interpreter.
-/

namespace Temporal.Test.Connection

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit := do
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def lowerHexDigit (character : Char) : Bool :=
  ('0' ≤ character && character ≤ '9') ||
    ('a' ≤ character && character ≤ 'f')

private def validUuidV4 (value : String) : Bool :=
  let characters := value.toList
  characters.length == 36 &&
    (List.range characters.length).all fun index =>
      let character := characters[index]!
      if #[8, 13, 18, 23].contains index then
        character == '-'
      else if index == 14 then
        character == '4'
      else if index == 19 then
        #['8', '9', 'a', 'b'].contains character
      else
        lowerHexDigit character

private def provider
    (calls : IO.Ref Nat) : Temporal.Worker.Connection.CredentialsProvider := do
  calls.modify (· + 1)
  pure (.ok {
    address := "http://127.0.0.1:1"
    temporalNamespace := "test-namespace"
    taskQueue := "test-queue"
  })

private def closeOwner
    (owner : Temporal.Worker.Connection.Owner) : IO Unit := do
  match ← owner.close with
  | .ok () => pure ()
  | .error _ => fail "process-unique connection owner failed to close"

private def testTaskQueueAcquisitionIsVersionBoundary : IO Unit := do
  let calls ← IO.mkRef (0 : Nat)
  let first ← match ←
      Temporal.Worker.Connection.createWithHooks (provider calls) {} with
    | .ok owner => pure owner
    | .error error =>
        fail s!"first process-unique connection owner failed: {repr error}"
  let secondResult ←
    Temporal.Worker.Connection.createWithHooks (provider calls) {}
  let second ← match secondResult with
    | .ok owner => pure owner
    | .error error =>
        closeOwner first
        fail s!"second process-unique connection owner failed: {repr error}"
  try
    let queuePrefix := "test-queue-"
    let identityPrefix := Temporal.Worker.Connection.identityPrefix
    for owner in #[first, second] do
      expectEq owner.temporalNamespace "test-namespace"
        "connection owner changed its provider-assigned namespace"
      expect (owner.taskQueue.startsWith queuePrefix)
        "task queue omitted the provider base or internal suffix"
      expect (owner.identity.startsWith identityPrefix)
        "worker identity omitted its internal process suffix"
      let queueSuffix :=
        (owner.taskQueue.drop queuePrefix.length).toString
      let identitySuffix :=
        (owner.identity.drop identityPrefix.length).toString
      expectEq queueSuffix identitySuffix
        "worker queue and process identity used different fresh suffixes"
      expect (validUuidV4 queueSuffix)
        "internally generated task-queue suffix was not UUIDv4"
    expect (first.taskQueue != second.taskQueue)
      "independent connection owners reused a Temporal task queue"
    expect (first.identity != second.identity)
      "independent connection owners reused a Temporal identity"
    expectEq (← calls.get) 2
      "independent owners did not perform independent access exchanges"
  finally
    closeOwner first
    closeOwner second

private def testInvalidAccessFailsOwnerFree : IO Unit := do
  let cases : Array (Temporal.Worker.Connection.Access ×
      (Temporal.Worker.Connection.Error → Bool) × String) := #[
    ({ address := "ftp://127.0.0.1:1", temporalNamespace := "n",
       taskQueue := "q" },
      (fun | .invalidAddress => true | _ => false),
      "an unsupported endpoint scheme was accepted"),
    ({ address := "http://127.0.0.1:1", temporalNamespace := " \t",
       taskQueue := "q" },
      (fun | .invalidNamespace => true | _ => false),
      "a blank namespace was accepted"),
    ({ address := "http://127.0.0.1:1", temporalNamespace := "n",
       taskQueue := "" },
      (fun | .invalidTaskQueue => true | _ => false),
      "a blank task-queue base was accepted"),
    ({ address := "http://127.0.0.1:1", temporalNamespace := "n",
       taskQueue := String.join (List.replicate 1000 "q") },
      (fun | .invalidTaskQueue => true | _ => false),
      "an oversized suffixed task queue was accepted")
  ]
  for (access, accepts, detail) in cases do
    match ← Temporal.Worker.Connection.createWithHooks
        (pure (.ok access)) {} with
    | .error error =>
        expect (accepts error) s!"{detail}: got {repr error}"
        expectEq error.failedAcquisitionOwnership .ownerFree
          "a pre-channel validation failure was not owner-free"
    | .ok owner =>
        closeOwner owner
        fail detail

private def testProviderFailureIsOwnerFree : IO Unit := do
  match ← Temporal.Worker.Connection.createWithHooks
      (pure (.error "control plane rejected the exchange")) {} with
  | .error (.access detail) =>
      expectEq detail "control plane rejected the exchange"
        "the provider failure detail was rewritten"
  | .error error => fail s!"provider failure was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "a failed provider exchange produced a connection owner"
  match ← Temporal.Worker.Connection.createWithHooks
      (throw (IO.userError "injected provider exception")) {} with
  | .error (.access _) => pure ()
  | .error error =>
      fail s!"a provider exception was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "a provider exception produced a connection owner"

def main : IO Unit := do
  testTaskQueueAcquisitionIsVersionBoundary
  testInvalidAccessFailsOwnerFree
  testProviderFailureIsOwnerFree
  IO.println "Temporal connection tests passed"

end Temporal.Test.Connection

def main : IO Unit :=
  Temporal.Test.Connection.main
