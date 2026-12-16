import Temporal.Client.Connection
import Grpc

/-!
# Standalone Client connection tests

These tests exercise the ownership boundary around the high-level Client:
configuration is acquired exactly once, invalid configuration never allocates
a channel, and every failure after channel allocation either proves cleanup or
returns the exact cleanup capability to its caller.

Set `TEMPORAL_LEAN_LIVE_ADDRESS` (and optionally
`TEMPORAL_LEAN_LIVE_NAMESPACE` and `TEMPORAL_LEAN_LIVE_BEARER_TOKEN`) to
include a read-only production-transport smoke test against a live Temporal
frontend.
-/

namespace Temporal.Test.ClientConnection

open Temporal.Client

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit := do
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def awaitSignal (promise : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait promise.result?
    | fail "test synchronization promise was dropped"

private def validAccess : Connection.Access := {
  address := "http://127.0.0.1:1"
  temporalNamespace := "payments"
  defaultTaskQueue := "payments-default"
  identity := "lean-client@test"
}

private def provider
    (calls : IO.Ref Nat)
    (access : Connection.Access := validAccess) :
    Connection.AccessProvider := do
  calls.modify (· + 1)
  pure (.ok access)

private def closeOwner (owner : Connection.Owner) : IO Unit := do
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"Client connection failed to close: {error}"

private def successfulHooks
    (configurations : IO.Ref (Array Grpc.ManagedChannel.Config))
    (probes : IO.Ref Nat) : Connection.CreationHooks := {
  createChannel := fun configuration => do
    configurations.modify (·.push configuration)
    Grpc.ManagedChannel.create configuration
  probeNamespaceIdentity := fun _ _ => do
    probes.modify (· + 1)
    pure (.ok "00000000-0000-0000-0000-000000000001")
}

private def testSuccessfulAcquisitionAndClose : IO Unit := do
  let providerCalls ← IO.mkRef 0
  let configurations ←
    IO.mkRef (#[] : Array Grpc.ManagedChannel.Config)
  let probes ← IO.mkRef 0
  let configuredSend := 6 * 1024 * 1024
  let configuredReceive := 9 * 1024 * 1024
  let some configuredDeadline :=
      Grpc.RpcDeadline.ofSeconds? 17
    | fail "test deadline was unexpectedly invalid"
  let some credential := Grpc.CredentialEntry.of?
      "authorization" "Bearer test-client-token"
    | fail "test credential was unexpectedly invalid"
  let externalStorage ← match Temporal.ExternalStorage.Config.create #[] with
    | .ok config => pure config
    | .error error => fail s!"empty external-storage config failed: {repr error}"
  let access : Connection.Access := {
    validAccess with
    credentials := Grpc.CallCredentials.ofEntries #[credential]
    deadline := configuredDeadline
    externalStorage := some externalStorage
    maxSendMessageBytes := configuredSend
    maxReceiveMessageBytes := configuredReceive
  }
  let owner ← match ← Connection.createWithHooks
      (provider providerCalls access)
      (successfulHooks configurations probes) with
    | .ok owner => pure owner
    | .error error =>
        fail s!"valid standalone Client connection failed: {repr error}"
  try
    expectEq (← providerCalls.get) 1
      "one acquisition consulted its access provider more than once"
    expectEq (← probes.get) 1
      "one acquisition probed its namespace more than once"
    let recorded ← configurations.get
    expectEq recorded.size 1
      "standalone Client acquisition did not create exactly one channel"
    let some configuration := recorded[0]?
      | fail "standalone Client acquisition lost its channel configuration"
    expectEq configuration.endpoint.canonicalIdentity "http://127.0.0.1:1"
      "standalone Client acquisition changed its canonical endpoint"
    expectEq configuration.maxSendMessageBytes configuredSend
      "outbound message ceiling did not reach the transport"
    expectEq configuration.maxReceiveMessageBytes configuredReceive
      "inbound message ceiling did not reach the transport"
    expectEq configuration.deadline configuredDeadline
      "per-call deadline did not reach the transport"
    expectEq (← configuration.credentials.fresh) #[credential]
      "per-call credentials did not reach the transport"
    expectEq owner.endpointIdentity "http://127.0.0.1:1"
      "owner lost its canonical endpoint identity"
    expectEq owner.namespaceIdentity
      "00000000-0000-0000-0000-000000000001"
      "owner lost its probed immutable namespace identity"
    expectEq owner.maxSendMessageBytes configuredSend
      "owner lost its outbound message ceiling"
    expectEq owner.maxReceiveMessageBytes configuredReceive
      "owner lost its inbound message ceiling"
    expectEq owner.config {
        temporalNamespace := access.temporalNamespace
        defaultTaskQueue := access.defaultTaskQueue
        identity := access.identity
        externalStorage := access.externalStorage
      }
      "owner changed the provider-assigned high-level Client configuration"
    expectEq owner.client.config owner.config
      "owned high-level Client did not retain the owner configuration"
  finally
    closeOwner owner

  -- Every shutdown entry point joins the same exact close generation.
  match ← owner.closeWithin 0 with
  | .settled (.ok ()) => pure ()
  | observation =>
      fail s!"post-close bounded observation was not settled: {repr observation}"
  match ← owner.closeBounded with
  | .settled (.ok ()) => pure ()
  | observation =>
      fail s!"post-close production observation was not settled: {repr observation}"
  closeOwner owner
  match ← owner.withWorkflowGeneration fun _ => pure () with
  | .error .channelClosed => pure ()
  | .error error =>
      fail s!"post-close generation access had the wrong error: {error}"
  | .ok () => fail "post-close generation access was admitted"
  let cancellation ← Grpc.Cancellation.create
  match ← owner.client.countWorkflowExecutions cancellation with
  | .error (.visibility (.transport .channelClosed)) => pure ()
  | .error error =>
      fail s!"owned Client had the wrong post-close error: {repr error}"
  | .ok _ => fail "owned high-level Client remained usable after close"
  match ← owner.service.namespaceIdentity owner.config.temporalNamespace with
  | .error (.transport .channelClosed) => pure ()
  | .error error =>
      fail s!"owned raw service had the wrong post-close error: {repr error}"
  | .ok _ => fail "owned raw service remained usable after close"

private def testIndependentAcquisitionsConsultProvider : IO Unit := do
  let providerCalls ← IO.mkRef 0
  let configurations ←
    IO.mkRef (#[] : Array Grpc.ManagedChannel.Config)
  let probes ← IO.mkRef 0
  let hooks := successfulHooks configurations probes
  let first ← match ← Connection.createWithHooks
      (provider providerCalls) hooks with
    | .ok owner => pure owner
    | .error error => fail s!"first Client owner failed: {repr error}"
  let secondResult ← Connection.createWithHooks
    (provider providerCalls) hooks
  let second ← match secondResult with
    | .ok owner => pure owner
    | .error error =>
        closeOwner first
        fail s!"second Client owner failed: {repr error}"
  try
    expectEq (← providerCalls.get) 2
      "independent acquisitions did not perform independent exchanges"
    expectEq (← configurations.get).size 2
      "independent acquisitions did not own independent channels"
    expectEq (← probes.get) 2
      "independent acquisitions did not probe independent namespaces"
  finally
    closeOwner first
    closeOwner second

private def testInvalidConfigurationIsOwnerFree : IO Unit := do
  let cases : Array (Connection.Access × (Client.Error → Bool) × String) := #[
    ({ validAccess with temporalNamespace := " \t" },
      (fun | .invalidField .temporalNamespace _ => true | _ => false),
      "a blank namespace was accepted"),
    ({ validAccess with defaultTaskQueue := "" },
      (fun | .invalidField .defaultTaskQueue _ => true | _ => false),
      "a blank default Task Queue was accepted"),
    ({ validAccess with identity := "\n" },
      (fun | .invalidField .identity _ => true | _ => false),
      "a blank Client identity was accepted")
  ]
  for (access, accepts, detail) in cases do
    let channels ← IO.mkRef 0
    let probes ← IO.mkRef 0
    let hooks : Connection.CreationHooks := {
      createChannel := fun configuration => do
        channels.modify (· + 1)
        Grpc.ManagedChannel.create configuration
      probeNamespaceIdentity := fun _ _ => do
        probes.modify (· + 1)
        pure (.ok "00000000-0000-0000-0000-000000000001")
    }
    match ← Connection.createWithHooks (pure (.ok access)) hooks with
    | .error (.initialization (.client error)) =>
        expect (accepts error) s!"{detail}: got {repr error}"
    | .error error => fail s!"{detail}: got {repr error}"
    | .ok owner =>
        closeOwner owner
        fail detail
    expectEq (← channels.get) 0
      "invalid Client configuration allocated a transport channel"
    expectEq (← probes.get) 0
      "invalid Client configuration invoked the namespace probe"

private def testAddressAndProviderFailuresAreOwnerFree : IO Unit := do
  let channels ← IO.mkRef 0
  let hooks : Connection.CreationHooks := {
    createChannel := fun configuration => do
      channels.modify (· + 1)
      Grpc.ManagedChannel.create configuration
  }
  match ← Connection.createWithHooks
      (pure (.ok { validAccess with address := "ftp://127.0.0.1:1" }))
      hooks with
  | .error .invalidAddress => pure ()
  | .error error => fail s!"invalid endpoint was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "unsupported endpoint scheme was accepted"
  expectEq (← channels.get) 0
    "an invalid endpoint allocated a transport channel"

  match ← Connection.createWithHooks
      (pure (.error "control plane rejected the exchange")) hooks with
  | .error (.access detail) =>
      expectEq detail "control plane rejected the exchange"
        "access-provider detail was rewritten"
  | .error error => fail s!"provider failure was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "a failed access exchange produced an owner"
  match ← Connection.createWithHooks
      (throw (IO.userError "injected provider exception")) hooks with
  | .error (.access _) => pure ()
  | .error error =>
      fail s!"provider exception was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "a provider exception produced an owner"
  expectEq (← channels.get) 0
    "an access-provider failure allocated a transport channel"

private def testClientPluginsConfigureAndIntercept : IO Unit := do
  let providerCalls ← IO.mkRef 0
  let channels ← IO.mkRef (#[] : Array Grpc.ManagedChannel.Config)
  let probes ← IO.mkRef 0
  let observed ← IO.mkRef (#[] : Array String)
  let interceptor : Temporal.ClientInterceptor.Interceptor := {
    before := fun operation => do
      observed.modify (·.push s!"before:{repr operation}")
      pure (.ok ())
    after := fun operation outcome =>
      observed.modify (·.push s!"after:{repr operation}:{repr outcome}")
  }
  let plugins : Array Connection.Plugin := #[
    {
      name := "identity"
      configure := fun access => .ok {
        access with
        identity := "plugin-client@test"
        defaultTaskQueue := "plugin-queue"
      }
    },
    {
      name := "telemetry"
      configure := fun access =>
        if access.identity == "plugin-client@test" then
          .ok { access with maxSendMessageBytes := 7 * 1024 * 1024 }
        else
          .error "prior plugin refinement was not visible"
      interceptors := #[interceptor]
    }
  ]
  let owner ← match ← Connection.createWithHooks
      (provider providerCalls) (successfulHooks channels probes)
      (plugins := plugins) with
    | .ok owner => pure owner
    | .error error => fail s!"Client plugin acquisition failed: {repr error}"
  expectEq owner.pluginNames #["identity", "telemetry"]
    "Client owner lost ordered plugin identity"
  expectEq owner.config.identity "plugin-client@test"
    "Client plugin did not refine the Client identity"
  expectEq owner.config.defaultTaskQueue "plugin-queue"
    "Client plugin did not refine the default Task Queue"
  expectEq owner.maxSendMessageBytes (7 * 1024 * 1024)
    "Client plugin refinement did not reach transport configuration"
  closeOwner owner
  let cancellation ← Grpc.Cancellation.create
  discard <| owner.client.countWorkflowExecutions cancellation
  let events ← observed.get
  expect (events.size == 2 &&
      events[0]!.startsWith "before:" && events[0]!.contains "count" &&
      events[1]!.startsWith "after:" && events[1]!.contains "failed")
    s!"Client plugin interceptor did not surround the configured RPC: {repr events}"

private def testClientPluginRejectionIsOwnerFree : IO Unit := do
  let providerCalls ← IO.mkRef 0
  let channels ← IO.mkRef 0
  let hooks : Connection.CreationHooks := {
    createChannel := fun configuration => do
      channels.modify (· + 1)
      Grpc.ManagedChannel.create configuration
  }
  let duplicate : Array Connection.Plugin := #[
    { name := "same" }, { name := "same" }
  ]
  match ← Connection.createWithHooks (provider providerCalls) hooks
      (plugins := duplicate) with
  | .error .invalidPlugins => pure ()
  | .error error => fail s!"duplicate plugins were reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "duplicate Client plugins were accepted"
  expectEq (← providerCalls.get) 0
    "invalid plugin names consulted the access provider"
  let rejecting : Array Connection.Plugin := #[{
    name := "rejecting"
    configure := fun _ => .error "configuration refused"
  }]
  match ← Connection.createWithHooks (provider providerCalls) hooks
      (plugins := rejecting) with
  | .error (.pluginConfiguration "rejecting" "configuration refused") => pure ()
  | .error error => fail s!"plugin rejection was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "rejecting Client plugin produced an owner"
  expectEq (← providerCalls.get) 1
    "plugin configuration did not use exactly one acquired Access value"
  expectEq (← channels.get) 0
    "plugin configuration rejection allocated a channel"

private def testChannelCreationFailureIsOwnerFree : IO Unit := do
  let probes ← IO.mkRef 0
  let hooks : Connection.CreationHooks := {
    createChannel := fun _ =>
      throw (IO.userError "injected channel-construction failure")
    probeNamespaceIdentity := fun _ _ => do
      probes.modify (· + 1)
      pure (.error .invalidNamespaceResponse)
  }
  match ← Connection.createWithHooks (pure (.ok validAccess)) hooks with
  | .error (.initialization .channelCreation) => pure ()
  | .error error =>
      fail s!"channel-construction failure was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "channel-construction failure produced an owner"
  expectEq (← probes.get) 0
    "namespace probing ran without an owned transport channel"

private def testInitializationFailuresCleanUp : IO Unit := do
  let initializationErrorHooks : Connection.CreationHooks := {
    probeNamespaceIdentity := fun _ _ =>
      pure (.error .invalidNamespaceResponse)
  }
  let error ← match ← Connection.createWithHooks
      (pure (.ok validAccess)) initializationErrorHooks with
    | .error error => pure error
    | .ok owner =>
        closeOwner owner
        fail "a failed namespace probe produced an owner"
  match error with
  | .initialization (.client (.exactStart .invalidNamespaceResponse)) =>
      pure ()
  | _ => fail s!"Client initialization failure was reclassified: {repr error}"
  expectEq error.failedAcquisitionOwnership .ownerFree
    "successfully compensated Client initialization retained cleanup custody"

  let raisedHooks : Connection.CreationHooks := {
    probeNamespaceIdentity := fun _ _ =>
      throw (IO.userError "injected namespace-probe exception")
  }
  let raised ← match ← Connection.createWithHooks
      (pure (.ok validAccess)) raisedHooks with
    | .error error => pure error
    | .ok owner =>
        closeOwner owner
        fail "a raised namespace probe produced an owner"
  match raised with
  | .initialization .namespaceProbeRaised => pure ()
  | _ => fail s!"raised namespace probe was reclassified: {repr raised}"
  expectEq raised.failedAcquisitionOwnership .ownerFree
    "successfully compensated probe exception retained cleanup custody"

private def testInvalidProbeIdentityCleansUp : IO Unit := do
  let oversized := String.join (List.replicate 257 "i")
  for identity in #["", oversized] do
    let hooks : Connection.CreationHooks := {
      probeNamespaceIdentity := fun _ _ => pure (.ok identity)
    }
    let error ← match ← Connection.createWithHooks
        (pure (.ok validAccess)) hooks with
      | .error error => pure error
      | .ok owner =>
          closeOwner owner
          fail "an invalid namespace identity produced a Client owner"
    match error with
    | .initialization (.client (.exactStart .invalidNamespaceResponse)) =>
        pure ()
    | _ =>
        fail s!"an invalid namespace identity was reclassified: {repr error}"
    expectEq error.failedAcquisitionOwnership .ownerFree
      "invalid namespace identity retained a compensated channel owner"

private def testUncertainInitializationCleanupRetainsOwner : IO Unit := do
  let hooks : Connection.CreationHooks := {
    probeNamespaceIdentity := fun _ _ =>
      pure (.error .invalidNamespaceResponse)
    beforeInitializationCleanup :=
      throw (IO.userError "injected cleanup-observation exception")
  }
  let acquisition ← Connection.createWithHooks (pure (.ok validAccess)) hooks
  match acquisition with
  | .error error@(.initializationCleanup
      (.client (.exactStart .invalidNamespaceResponse))
      .raised cleanupOwner) =>
      expectEq error.failedAcquisitionOwnership .cleanupUncertain
        "uncertain cleanup did not report retained ownership"
      match ← cleanupOwner.close with
      | .ok () => pure ()
      | .error closeError =>
          fail s!"retained cleanup owner could not settle: {closeError}"
      -- The retained capability joins the same idempotent close generation.
      match ← cleanupOwner.close with
      | .ok () => pure ()
      | .error closeError =>
          fail s!"retained cleanup owner was not idempotent: {closeError}"
  | .error error =>
      fail s!"uncertain cleanup lost its exact cause or owner: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "uncertain initialization cleanup produced a usable owner"

private def testNeedsDriverCleanupRetainsOwner : IO Unit := do
  let hooks : Connection.CreationHooks := {
    createChannel := fun configuration =>
      Grpc.ManagedChannel.createWith {
        Grpc.ManagedChannel.Dependencies.production with
        beforeClaimedCloseTask :=
          throw (IO.userError "injected close-task allocation failure")
      } configuration
    probeNamespaceIdentity := fun _ _ =>
      pure (.error .invalidNamespaceResponse)
    initializationCleanupBudgetMilliseconds := 0
  }
  let acquisition ← Connection.createWithHooks (pure (.ok validAccess)) hooks
  match acquisition with
  | .error error@(.initializationCleanup
      (.client (.exactStart .invalidNamespaceResponse))
      .needsDriver cleanupOwner) =>
      expectEq error.failedAcquisitionOwnership .cleanupUncertain
        "unpublished cleanup driver did not retain exact custody"
      -- Joining close retries the same custody and uses its inline fallback.
      match ← cleanupOwner.close with
      | .ok () => pure ()
      | .error closeError =>
          fail s!"needs-driver cleanup owner could not settle: {closeError}"
  | .error error =>
      fail s!"needs-driver cleanup was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "needs-driver initialization cleanup produced a usable owner"

private def testStillClosingCleanupRetainsOwner : IO Unit := do
  let publicationEntered ← IO.Promise.new
  let allowPublication ← IO.Promise.new
  let hooks : Connection.CreationHooks := {
    createChannel := fun configuration =>
      Grpc.ManagedChannel.createWith {
        Grpc.ManagedChannel.Dependencies.production with
        beforeCloseCompletionPublication := do
          publicationEntered.resolve (some ())
          awaitSignal allowPublication
      } configuration
    probeNamespaceIdentity := fun _ _ =>
      pure (.error .invalidNamespaceResponse)
    initializationCleanupBudgetMilliseconds := 0
  }
  let acquisition ← Connection.createWithHooks (pure (.ok validAccess)) hooks
  match acquisition with
  | .error error@(.initializationCleanup
      (.client (.exactStart .invalidNamespaceResponse))
      .stillClosing cleanupOwner) =>
      expectEq error.failedAcquisitionOwnership .cleanupUncertain
        "in-flight cleanup driver did not retain exact custody"
      awaitSignal publicationEntered
      allowPublication.resolve (some ())
      match ← cleanupOwner.close with
      | .ok () => pure ()
      | .error closeError =>
          fail s!"still-closing cleanup owner could not settle: {closeError}"
  | .error error =>
      allowPublication.resolve (some ())
      fail s!"still-closing cleanup was reclassified: {repr error}"
  | .ok owner =>
      allowPublication.resolve (some ())
      closeOwner owner
      fail "still-closing initialization cleanup produced a usable owner"

private def testTerminalCleanupRetainsOwner : IO Unit := do
  let hooks : Connection.CreationHooks := {
    createChannel := fun configuration =>
      Grpc.ManagedChannel.createWith {
        Grpc.ManagedChannel.Dependencies.production with
        beforeCloseCompletionPublication :=
          throw (IO.userError "injected close-completion publication failure")
      } configuration
    probeNamespaceIdentity := fun _ _ =>
      pure (.error .invalidNamespaceResponse)
  }
  let acquisition ← Connection.createWithHooks (pure (.ok validAccess)) hooks
  match acquisition with
  | .error error@(.initializationCleanup
      (.client (.exactStart .invalidNamespaceResponse))
      (.terminal .completionDropped) cleanupOwner) =>
      expectEq error.failedAcquisitionOwnership .cleanupUncertain
        "terminal cleanup failure did not retain its exact owner"
      match ← cleanupOwner.close with
      | .error .completionDropped => pure ()
      | .error closeError =>
          fail s!"terminal cleanup changed its close error: {closeError}"
      | .ok () => fail "terminal cleanup failure disappeared on join"
  | .error error =>
      fail s!"terminal cleanup failure was reclassified: {repr error}"
  | .ok owner =>
      closeOwner owner
      fail "terminal initialization cleanup produced a usable owner"

-- Public, test-only Ed25519 fixtures. The CA (seed 2a repeated) signed
-- a v3 serverAuth leaf for localhost and 127.0.0.1 (seed 07 repeated).
-- The certificate validity windows overlap from 2020 through 2118.
private def loopbackCA := r#"-----BEGIN CERTIFICATE-----
MIIBZzCCARmgAwIBAgIBCjAFBgMrZXAwKDEmMCQGA1UEAwwdVGVtcG9yYWwgU0RL
IGxvb3BiYWNrIHRlc3QgQ0EwIBcNMjAwMTAxMDAwMDAwWhgPMjEyMDAxMDEwMDAw
MDBaMCgxJjAkBgNVBAMMHVRlbXBvcmFsIFNESyBsb29wYmFjayB0ZXN0IENBMCow
BQYDK2VwAyEAGX9rI+FshTLGq8g4+s1ep4m+DHaykgM0A5v6iz02jWGjZjBkMB8G
A1UdIwQYMBaAFNIk53cVlhcZYx/d7vM4KnRT48wtMBIGA1UdEwEB/wQIMAYBAf8C
AQAwDgYDVR0PAQH/BAQDAgEGMB0GA1UdDgQWBBTSJOd3FZYXGWMf3e7zOCp0U+PM
LTAFBgMrZXADQQDz2SC6wHvesxTcNSxMAraGQRVnm5rJEk+TC2n1FeZ9laL0EU1J
KHqU4LZa3WQeXpKTOLefDG7Lz2zX6vT7r08B
-----END CERTIFICATE-----
"#

private def localhostCertificate := r#"-----BEGIN CERTIFICATE-----
MIIBgDCCATKgAwIBAgIBCzAFBgMrZXAwKDEmMCQGA1UEAwwdVGVtcG9yYWwgU0RL
IGxvb3BiYWNrIHRlc3QgQ0EwIBcNMjAwMTAxMDAwMDAwWhgPMjExOTAxMDEwMDAw
MDBaMBQxEjAQBgNVBAMMCWxvY2FsaG9zdDAqMAUGAytlcAMhAOpKbGPinFIKvvVQ
exMuxfmVR3auvr57kkIe6mkURtIso4GSMIGPMAwGA1UdEwEB/wQCMAAwDgYDVR0P
AQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBoGA1UdEQQTMBGCCWxvY2Fs
aG9zdIcEfwAAATAdBgNVHQ4EFgQUTF7OQCOgNB7irP/MTRcVSoVPAuUwHwYDVR0j
BBgwFoAU0iTndxWWFxljH93u8zgqdFPjzC0wBQYDK2VwA0EAJdm2t3KrZFOr2SZP
rDSaDNAopsxHLkqeBFXauoM/l2y6LoekmY8DfZWlEV84vLSIBHAs4yQIs7SElNK+
Mx3/Bw==
-----END CERTIFICATE-----
"#

private def namespaceId := "00000000-0000-0000-0000-00000000000a"

open _root_.temporal.api.workflowservice.v1 in
private def loopbackService : Grpc.Registry :=
  Grpc.Registry.empty
    |>.registerUnary Temporal.Proto.describeNamespaceMethod (fun request => do
      let .ok probe := DescribeNamespaceRequest.decode request.data
        | throw (Grpc.Status.invalidArgument "invalid namespace probe")
      unless probe.«namespace» == "payments" && !probe.weak_consistency do
        throw (Grpc.Status.invalidArgument "wrong namespace probe")
      let .ok data := DescribeNamespaceResponse.encode {
          namespace_info := some { name := probe.«namespace», id := namespaceId }
        } | throw (Grpc.Status.internal "could not encode namespace")
      return { data, status := Grpc.Status.ok })
    |>.registerUnary Temporal.Proto.countWorkflowExecutionsMethod (fun request => do
      let .ok count := CountWorkflowExecutionsRequest.decode request.data
        | throw (Grpc.Status.invalidArgument "invalid visibility request")
      unless count.«namespace» == "payments" && count.query == "WorkflowType = 'Charge'" do
        throw (Grpc.Status.invalidArgument "wrong visibility request")
      let .ok data := CountWorkflowExecutionsResponse.encode { count := 37 }
        | throw (Grpc.Status.internal "could not encode count")
      return { data, status := Grpc.Status.ok })

open _root_.temporal.api.workflowservice.v1 in
private def testStartContainmentRetirement (failProbe direct : Bool) : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let token := "generation-A".toUTF8
  let registry := loopbackService
    |>.registerUnary Temporal.Proto.startWorkflowExecutionMethod (fun _ => do
      let first ← calls.modifyGet fun log => (log.isEmpty, log.push "start")
      -- A malformed fresh response transfers a token. A retry on B would
      -- deduplicate the request without repeating that token.
      let .ok data := StartWorkflowExecutionResponse.encode {
          run_id := "run-1"
          started := first
          first_execution_run_id := if first then "other-run" else "run-1"
          eager_workflow_task := if first then some { task_token := token } else none
        } | throw (Grpc.Status.internal "could not encode Start")
      return { data, status := Grpc.Status.ok })
    |>.registerUnary Temporal.Proto.getSystemInfoMethod (fun _ => do
      calls.modify (·.push "probe")
      if failProbe then throw (Grpc.Status.error .unavailable "probe unavailable")
      let .ok data := GetSystemInfoResponse.encode { capabilities := some { sdk_metadata := true } }
        | throw (Grpc.Status.internal "could not encode capabilities")
      return { data, status := Grpc.Status.ok })
    |>.registerUnary Temporal.Proto.respondWorkflowTaskFailedMethod (fun request => do
      let .ok failed := RespondWorkflowTaskFailedRequest.decode request.data
        | throw (Grpc.Status.invalidArgument "invalid settlement")
      if failed.task_token == token then calls.modify (·.push "settle")
      throw (Grpc.Status.error .unavailable "settlement unavailable"))
  let server ← Grpc.Server.serve registry { address := Grpc.Server.loopback 0 }
  try
    let port := match server.localAddress with
      | .v4 addr => addr.port
      | .v6 addr => addr.port
    let some deadline := Grpc.RpcDeadline.ofSeconds? 15 | fail "invalid test deadline"
    let access := { validAccess with address := s!"http://127.0.0.1:{port}", deadline }
    let generations ← IO.mkRef 0
    let owner ← match ← Connection.createWithHooks (pure (.ok access)) {
        createChannel := Grpc.ManagedChannel.createWith {
          Grpc.ManagedChannel.Dependencies.production with
          beforeInitializationOpen := generations.modify (· + 1)
        }
      } { next := pure "request-1" } { sleepMs := fun _ => calls.modify (·.push "retry") } with
      | .ok owner => pure owner
      | .error error => fail s!"could not connect to the Start service: {repr error}"
    try
      let detail ← if direct then do
          let .error (.eagerTaskHandoff detail) ← owner.service.startWithCancellation
              (← Grpc.Cancellation.create) {
                «namespace» := access.temporalNamespace
                workflow_id := "workflow-1"
                request_eager_execution := true
              } | fail "generation teardown masked the wire handoff failure"
          pure detail
        else do
          let codec : Temporal.Payloads.Codec Unit := {
            encode := fun _ => {}
            decode := fun _ => .ok ()
          }
          let .error (.exactStart (.eagerTaskHandoff detail)) ← owner.client.startWorkflowEager
              { name := "Charge", inputCodec := codec, resultCodec := codec }
              () { workflowId := "workflow-1" } {
                temporalNamespace := access.temporalNamespace
                taskQueue := access.defaultTaskQueue
                accept := fun _ => fail "malformed Start reached the Worker"
                contain := fun _ _ => fail "malformed Start escaped wire containment"
              } | fail "ExactStart lost the handoff failure during generation teardown"
          pure detail
      expect (detail.contains (if failProbe then "SDK metadata" else "settlement failed"))
        "Start lost the original containment diagnostic"
      expectEq (← calls.get) (if failProbe then #["start", "probe"] else #["start", "probe", "settle"])
        "unresolved custody triggered another Start"
      expectEq (← generations.get) 1 "Start selected a replacement generation"
    finally
      closeOwner owner
  finally
    Grpc.Server.shutdown server
    Grpc.Server.wait server

private def callLoopback (port : UInt16) : IO Unit := do
  -- Inject only the test trust source. Keep the production resolver, connector,
  -- hostname and ALPN checks, namespace probe, and WorkflowService channel.
  let dependencies := { Grpc.ManagedChannel.Dependencies.production with
    loadTrust := Http2.TrustAnchors.loadWith { Http2.TrustAnchors.productionBackend with
      getEnvironment := fun _ => pure (some "loopback-ca.pem")
      read := fun _ => pure (.ok loopbackCA.toUTF8)
    }
  }
  let owner ← match ← Connection.createWithHooks
      (pure (.ok { validAccess with address := s!"https://localhost:{port}" }))
      { createChannel := Grpc.ManagedChannel.createWith dependencies } with
    | .ok owner => pure owner
    | .error error => fail s!"TLS namespace probe failed: {repr error}"
  try
    expectEq owner.client.namespaceIdentity? (some namespaceId) "TLS namespace probe"
    let cancellation ← Grpc.Cancellation.create
    match ← owner.client.countWorkflowExecutions cancellation "WorkflowType = 'Charge'" with
    | .ok response => expectEq response.count 37 "TLS visibility count"
    | .error error => fail s!"TLS CountWorkflowExecutions failed: {repr error}"
  finally
    closeOwner owner

private def testLoopbackTls : IO Unit := do
  let chain ← IO.ofExcept (TLS13.X509.PEM.decodeCertificates localhostCertificate)
  let server ← Grpc.Server.serveTls loopbackService
    { certificateChain := chain, signingKey := ByteArray.mk (Array.replicate 32 7) }
    { address := Grpc.Server.loopback 0 }
  try
    let port := match server.localAddress with
      | .v4 addr => addr.port
      | .v6 addr => addr.port
    let client ← IO.asTask (callLoopback port) .dedicated
    match ← IO.wait client with
    | .ok () => IO.println "Loopback TLS DescribeNamespace and CountWorkflowExecutions passed"
    | .error error => throw error
  finally
    Grpc.Server.shutdown server
    Grpc.Server.wait server

private def liveSmoke : IO Unit := do
  let some address ← IO.getEnv "TEMPORAL_LEAN_LIVE_ADDRESS" | return
  let temporalNamespace :=
    (← IO.getEnv "TEMPORAL_LEAN_LIVE_NAMESPACE").getD "default"
  let credentials ← match ← IO.getEnv
      "TEMPORAL_LEAN_LIVE_BEARER_TOKEN" with
    | none => pure Grpc.CallCredentials.anonymous
    | some token =>
        let some entry := Grpc.CredentialEntry.of?
            "authorization" ("Bearer " ++ token)
          | fail "live bearer token was not valid gRPC metadata"
        pure <| Grpc.CallCredentials.ofEntries #[entry]
  let owner ← match ← Connection.create (pure (.ok {
      address
      temporalNamespace
      defaultTaskQueue := "temporal-sdk-lean-client-smoke"
      identity := "temporal-sdk-lean-client-smoke"
      credentials
    })) with
    | .ok owner => pure owner
    | .error error => fail s!"live Client connection failed: {repr error}"
  try
    let cancellation ← Grpc.Cancellation.create
    match ← owner.client.countWorkflowExecutions cancellation with
    | .ok _ => pure ()
    | .error error =>
        fail s!"live Workflow visibility round trip failed: {repr error}"
  finally
    closeOwner owner

def main : IO Unit := do
  testSuccessfulAcquisitionAndClose
  testIndependentAcquisitionsConsultProvider
  testInvalidConfigurationIsOwnerFree
  testAddressAndProviderFailuresAreOwnerFree
  testClientPluginsConfigureAndIntercept
  testClientPluginRejectionIsOwnerFree
  testChannelCreationFailureIsOwnerFree
  testInitializationFailuresCleanUp
  testInvalidProbeIdentityCleansUp
  testUncertainInitializationCleanupRetainsOwner
  testNeedsDriverCleanupRetainsOwner
  testStillClosingCleanupRetainsOwner
  testTerminalCleanupRetainsOwner
  for failProbe in [true, false] do
    testStartContainmentRetirement failProbe false
    testStartContainmentRetirement failProbe true
  testLoopbackTls
  liveSmoke
  IO.println "Temporal standalone Client connection tests passed"

end Temporal.Test.ClientConnection

def main : IO Unit :=
  Temporal.Test.ClientConnection.main
