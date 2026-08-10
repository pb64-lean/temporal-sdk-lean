import Temporal.Worker.Connection

/-!
# Connection acquisition tests

The default `.shared` policy must poll exactly the provider's task queue so
worker fleets can share one queue, while the opt-in `.processPrivate` policy
must mint a fresh queue suffix per acquisition.  Worker identities stay
process-unique under either policy.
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

/--
The wire-visible worker identity prefix, pinned independently of the
production constant so any drift of the prefix breaks this suite.
-/
private def pinnedIdentityPrefix : String := "temporal-lean-worker-"

/--
The shared-queue provider deliberately omits `taskQueuePolicy`, so this
suite exercises the `Access` default itself and fails if the default ever
stops being `.shared`.
-/
private def provider
    (calls : IO.Ref Nat) : Temporal.Worker.Connection.AccessProvider := do
  calls.modify (· + 1)
  pure (.ok {
    address := "http://127.0.0.1:1"
    temporalNamespace := "test-namespace"
    taskQueue := "test-queue"
  })

private def processPrivateProvider
    (calls : IO.Ref Nat) : Temporal.Worker.Connection.AccessProvider := do
  calls.modify (· + 1)
  pure (.ok {
    address := "http://127.0.0.1:1"
    temporalNamespace := "test-namespace"
    taskQueue := "test-queue"
    taskQueuePolicy := .processPrivate
  })

private def recordingHooks
    (configurations : IO.Ref (Array Temporal.Transport.Configuration)) :
    Temporal.Worker.Connection.CreationHooks := {
  createChannel := fun configuration => do
    configurations.modify (·.push configuration)
    Temporal.Transport.SharedChannel.create configuration
}

private def closeOwner
    (owner : Temporal.Worker.Connection.Owner) : IO Unit := do
  match ← owner.close with
  | .ok () => pure ()
  | .error _ => fail "connection owner failed to close"

private def expectFreshIdentity
    (owner : Temporal.Worker.Connection.Owner) : IO Unit := do
  expectEq Temporal.Worker.Connection.identityPrefix pinnedIdentityPrefix
    "the production worker identity prefix drifted from its pinned value"
  expect (owner.identity.startsWith pinnedIdentityPrefix)
    "worker identity omitted its pinned prefix"
  expect (validUuidV4
      (owner.identity.drop pinnedIdentityPrefix.length).toString)
    "internally generated worker identity suffix was not UUIDv4"

private def testSharedTaskQueueIsDefault : IO Unit := do
  let calls ← IO.mkRef (0 : Nat)
  let first ← match ←
      Temporal.Worker.Connection.createWithHooks (provider calls) {} with
    | .ok owner => pure owner
    | .error error =>
        fail s!"first shared-queue connection owner failed: {repr error}"
  let secondResult ←
    Temporal.Worker.Connection.createWithHooks (provider calls) {}
  let second ← match secondResult with
    | .ok owner => pure owner
    | .error error =>
        closeOwner first
        fail s!"second shared-queue connection owner failed: {repr error}"
  try
    for owner in #[first, second] do
      expectEq owner.temporalNamespace "test-namespace"
        "connection owner changed its provider-assigned namespace"
      -- Exact equality: this assertion fails if any suffix returns to the
      -- default path, so shared queues stay the default deployment model.
      expectEq owner.taskQueue "test-queue"
        "the default policy did not poll exactly the provider's task queue"
      expectFreshIdentity owner
    expectEq first.taskQueue second.taskQueue
      "independent shared-queue owners diverged from the provider queue"
    expect (first.identity != second.identity)
      "independent connection owners reused a Temporal identity"
    expectEq (← calls.get) 2
      "independent owners did not perform independent access exchanges"
  finally
    closeOwner first
    closeOwner second

private def testMessageSizeConfigurationAndDefaults : IO Unit := do
  let defaultCalls ← IO.mkRef (0 : Nat)
  let defaultConfigurations ←
    IO.mkRef (#[] : Array Temporal.Transport.Configuration)
  let defaultOwner ← match ←
      Temporal.Worker.Connection.createWithHooks
        (provider defaultCalls) (recordingHooks defaultConfigurations) with
    | .ok owner => pure owner
    | .error error =>
        fail s!"default message-size connection failed: {repr error}"
  try
    let configurations ← defaultConfigurations.get
    expectEq configurations.size 2
      "default connection did not configure both owned channels"
    expect (configurations.all fun configuration =>
        configuration.maxSendMessageBytes ==
          Temporal.Transport.defaultMaxMessageBytes &&
        configuration.maxReceiveMessageBytes ==
          Temporal.Transport.defaultMaxMessageBytes)
      "Access defaults did not reach both transport channel configurations"
    expectEq defaultOwner.maxSendMessageBytes
      Temporal.Transport.defaultMaxMessageBytes
      "connection owner changed the default outbound request ceiling"
  finally
    closeOwner defaultOwner

  let configuredSend := 6 * 1024 * 1024
  let configuredReceive := 9 * 1024 * 1024
  let configuredConfigurations ←
    IO.mkRef (#[] : Array Temporal.Transport.Configuration)
  let configuredOwner ← match ←
      Temporal.Worker.Connection.createWithHooks
        (pure (.ok {
          address := "http://127.0.0.1:1"
          temporalNamespace := "configured-namespace"
          taskQueue := "configured-queue"
          maxSendMessageBytes := configuredSend
          maxReceiveMessageBytes := configuredReceive
        })) (recordingHooks configuredConfigurations) with
    | .ok owner => pure owner
    | .error error =>
        fail s!"configured message-size connection failed: {repr error}"
  try
    let configurations ← configuredConfigurations.get
    expectEq configurations.size 2
      "configured connection did not configure both owned channels"
    expect (configurations.all fun configuration =>
        configuration.maxSendMessageBytes == configuredSend &&
        configuration.maxReceiveMessageBytes == configuredReceive)
      "configured message ceilings did not reach both transport channels"
    expectEq configuredOwner.maxSendMessageBytes configuredSend
      "connection owner lost its configured outbound request ceiling"
  finally
    closeOwner configuredOwner

private def testProcessPrivateQueuePolicyMintsFreshSuffixes : IO Unit := do
  let calls ← IO.mkRef (0 : Nat)
  let first ← match ← Temporal.Worker.Connection.createWithHooks
      (processPrivateProvider calls) {} with
    | .ok owner => pure owner
    | .error error =>
        fail s!"first process-private connection owner failed: {repr error}"
  let secondResult ← Temporal.Worker.Connection.createWithHooks
    (processPrivateProvider calls) {}
  let second ← match secondResult with
    | .ok owner => pure owner
    | .error error =>
        closeOwner first
        fail s!"second process-private connection owner failed: {repr error}"
  try
    let queuePrefix := "test-queue-"
    for owner in #[first, second] do
      expectEq owner.temporalNamespace "test-namespace"
        "connection owner changed its provider-assigned namespace"
      expect (owner.taskQueue.startsWith queuePrefix)
        "process-private queue omitted the provider base or fresh suffix"
      expectFreshIdentity owner
      let queueSuffix :=
        (owner.taskQueue.drop queuePrefix.length).toString
      let identitySuffix :=
        (owner.identity.drop pinnedIdentityPrefix.length).toString
      expectEq queueSuffix identitySuffix
        "worker queue and process identity used different fresh suffixes"
      expect (validUuidV4 queueSuffix)
        "internally generated task-queue suffix was not UUIDv4"
    expect (first.taskQueue != second.taskQueue)
      "independent process-private owners reused a Temporal task queue"
    expect (first.identity != second.identity)
      "independent connection owners reused a Temporal identity"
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
      "a blank task queue was accepted"),
    ({ address := "http://127.0.0.1:1", temporalNamespace := "n",
       taskQueue := String.join (List.replicate 1001 "q") },
      (fun | .invalidTaskQueue => true | _ => false),
      "an oversized shared task queue was accepted"),
    ({ address := "http://127.0.0.1:1", temporalNamespace := "n",
       taskQueue := String.join (List.replicate 1000 "q"),
       taskQueuePolicy := .processPrivate },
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
  testSharedTaskQueueIsDefault
  testMessageSizeConfigurationAndDefaults
  testProcessPrivateQueuePolicyMintsFreshSuffixes
  testInvalidAccessFailsOwnerFree
  testProviderFailureIsOwnerFree
  IO.println "Temporal connection tests passed"

end Temporal.Test.Connection

def main : IO Unit :=
  Temporal.Test.Connection.main
