import Temporal.Client.Client
import Temporal.Client.WorkflowClient
import Temporal.Transport.Channel

/-!
# High-level Client connection owner

This module owns the one reconnecting WorkflowService channel beneath a
`Temporal.Client.Client`.  Acquisition resolves endpoint and Client defaults
once, validates every local identity before allocating transport ownership,
then performs the production-equivalent namespace probe before constructing
the high-level Client over that exact channel.

Credential material remains a per-call transport capability.  Put rotating
credentials in `Access.credentials` with `CallCredentials.ofProvider`; the
access provider itself is invoked exactly once per acquisition.

If Client initialization fails after the channel has been allocated, the
constructor requests a bounded compensating close.  A close which is not
authoritatively successful returns the exact partial owner to the caller, so
transport custody is never hidden behind an ordinary initialization error.
-/

namespace Temporal.Client.Connection

/-- Complete endpoint, Client-default, and transport configuration. -/
structure Access where
  /-- `http[s]://host[:port]` endpoint text, parsed with the SDK policy. -/
  address : String
  temporalNamespace : String
  defaultTaskQueue : String
  identity : String
  credentials : Temporal.Transport.CallCredentials := .anonymous
  deadline : Temporal.Transport.RpcDeadline := .default
  /-- Bounded replay policy for safe or canonically deduplicated service RPCs. -/
  rpcRetryPolicy : Temporal.WorkflowClient.RpcRetryPolicy := .default
  /-- Optional claim-check storage used by the high-level Client data path. -/
  externalStorage : Option Temporal.ExternalStorage.Config := none
  /-- Maximum uncompressed bytes accepted for one outbound request message. -/
  maxSendMessageBytes : Nat := Temporal.Transport.defaultMaxMessageBytes
  /-- Maximum bytes accepted for one inbound response message. -/
  maxReceiveMessageBytes : Nat := Temporal.Transport.defaultMaxMessageBytes

namespace Access

def clientConfig (access : Access) : Temporal.Client.Config := {
  temporalNamespace := access.temporalNamespace
  defaultTaskQueue := access.defaultTaskQueue
  identity := access.identity
  externalStorage := access.externalStorage
}

end Access

/--
Caller-supplied acquisition effect. It is invoked exactly once and is not a
credential-refresh seam; rotating credentials belong in `Access.credentials`.
-/
abbrev AccessProvider := IO (Except String Access)

/--
Client extension applied before transport allocation. Plugins refine immutable
connection options in declaration order and contribute ordered RPC
interceptors to the resulting high-level Client. Configuration rejection is
owner-free and performs no channel effect.
-/
structure Plugin where
  name : String
  configure : Access → Except String Access := pure
  interceptors : Array Temporal.ClientInterceptor.Interceptor := #[]

/--
Deterministic construction seams with production-equivalent defaults.
`probeNamespaceIdentity` runs only after the exact channel has been allocated.
It can return probe evidence or failure but cannot substitute the Client or
service backed by that channel.
-/
structure CreationHooks where
  createChannel :
    Temporal.Transport.Configuration →
      IO (Temporal.Transport.SharedChannel Grpc.Client.Connection) :=
    Temporal.Transport.SharedChannel.create
  probeNamespaceIdentity :
    Temporal.WorkflowClient.Client →
      String → IO (Except Temporal.WorkflowClient.Error String) :=
    fun client temporalNamespace =>
      client.service.namespaceIdentity temporalNamespace
  initializationCleanupBudgetMilliseconds : Nat :=
    Temporal.Transport.productionCloseBudgetMilliseconds
  beforeInitializationCleanup : IO Unit := pure ()

/-- The operation which failed while acquiring a Client connection. -/
inductive InitializationFailure where
  /-- Allocation of the lazy shared channel raised before returning an owner. -/
  | channelCreation
  /-- High-level Client validation or namespace probing failed. -/
  | client (error : Temporal.Client.Error)
  /-- The injected or production namespace probe raised unexpectedly. -/
  | namespaceProbeRaised
deriving Repr

/-- Why compensating close of a partially initialized channel did not settle. -/
inductive InitializationCleanupFailure where
  | terminal (error : Temporal.Transport.CloseError)
  | stillClosing
  | needsDriver
  | raised
deriving BEq, DecidableEq, Repr

/--
The exact channel owner retained when failed Client initialization could not be
cleaned up authoritatively. Both operations are idempotent views of the same
close generation.
-/
structure InitializationCleanupOwner where
  closeWithin : Nat → IO Temporal.Transport.CloseObservation
  close : IO (Except Temporal.Transport.CloseError Unit)

instance : Repr InitializationCleanupOwner where
  reprPrec _ _ :=
    Std.Format.text "[retained Temporal Client initialization owner]"

inductive Error where
  | access (detail : String)
  | invalidPlugins
  | pluginConfiguration (name detail : String)
  | invalidAddress
  /--
  Owner-free acquisition failure. For `.client`, this includes Config
  validation before allocation and post-allocation failure whose compensating
  close settled successfully.
  -/
  | initialization (failure : InitializationFailure)
  /--
  Failed initialization plus unresolved exact channel custody. Callers must
  retain `owner` and refuse a replacement acquisition until close settles.
  -/
  | initializationCleanup
      (cause : InitializationFailure)
      (failure : InitializationCleanupFailure)
      (owner : InitializationCleanupOwner)
deriving Repr

/-- Local ownership provenance attached to a failed acquisition. -/
inductive FailedAcquisitionOwnership where
  | ownerFree
  | cleanupUncertain
deriving BEq, DecidableEq, Repr

namespace Error

def failedAcquisitionOwnership : Error → FailedAcquisitionOwnership
  | .initializationCleanup _ _ _ => .cleanupUncertain
  | _ => .ownerFree

end Error

/--
The lifetime owner for one high-level Client and its reconnecting transport.
`service` is a public escape hatch backed by the same private channel; after
close, its calls fail through the channel-closed path. The higher-rank low-level
Client is not stored; `withWorkflowGeneration` reconstructs it when needed,
which keeps this owner universe-small enough to return through `IO`.
-/
structure Owner where
  client : Temporal.Client.Client
  service : Temporal.WorkflowClient.Service
  config : Temporal.Client.Config
  /-- Canonical scheme/host/effective-port identity; contains no credentials. -/
  endpointIdentity : String
  maxSendMessageBytes : Nat
  maxReceiveMessageBytes : Nat
  /-- Validated plugin identities in declaration order. -/
  pluginNames : Array String
  private channel :
    Temporal.Transport.SharedChannel Grpc.Client.Connection

/-- Request close and observe it through one absolute monotonic deadline. -/
def Owner.closeUntil (owner : Owner) (deadline : Nat) :
    IO Temporal.Transport.CloseObservation :=
  owner.channel.awaitCloseUntil deadline

/-- Request close and observe it for one relative monotonic budget. -/
def Owner.closeWithin (owner : Owner) (milliseconds : Nat) :
    IO Temporal.Transport.CloseObservation :=
  owner.channel.closeWithin milliseconds

/-- Production bounded close using the shared transport observation budget. -/
def Owner.closeBounded (owner : Owner) :
    IO Temporal.Transport.CloseObservation :=
  owner.closeWithin Temporal.Transport.productionCloseBudgetMilliseconds

/--
Stop new calls, join every admitted call and initialization, and close every
transport generation acquired by this Client.
-/
def Owner.close (owner : Owner) :
    IO (Except Temporal.Transport.CloseError Unit) :=
  Temporal.Transport.SharedChannel.close owner.channel

/--
Run a compound WorkflowService action on one exact retained connection
generation. The generation capability is revoked when the callback returns.
-/
def Owner.withWorkflowGeneration
    (owner : Owner)
    (action : Temporal.WorkflowClient.Service → IO Result) :
    IO (Except Temporal.Transport.CallError Result) :=
  let client :=
    Temporal.WorkflowClient.Client.ofSharedChannel owner.channel
  client.withServiceGeneration action

private def refinedConfiguration
    (access : Access) :
    Except Error Temporal.Transport.Configuration := do
  let endpoint ← match Temporal.Transport.parseEndpoint access.address with
    | .ok endpoint => pure endpoint
    | .error _ => throw .invalidAddress
  pure {
    endpoint
    credentials := access.credentials
    deadline := access.deadline
    maxSendMessageBytes := access.maxSendMessageBytes
    maxReceiveMessageBytes := access.maxReceiveMessageBytes
  }

private def validPlugins (plugins : Array Plugin) : Bool :=
  let names := plugins.map (fun plugin => plugin.name)
  names.all Temporal.Identifiers.isSafeNonBlank &&
    names.eraseDups.size == names.size

private def configureAccess
    (plugins : Array Plugin) (initial : Access) : Except Error Access :=
  plugins.foldlM (fun access plugin =>
    match plugin.configure access with
    | .ok configured => pure configured
    | .error detail => throw (.pluginConfiguration plugin.name detail)) initial

private def cleanupOwner
    (channel : Temporal.Transport.SharedChannel Grpc.Client.Connection) :
    InitializationCleanupOwner := {
  closeWithin := fun milliseconds => channel.closeWithin milliseconds
  close := Temporal.Transport.SharedChannel.close channel
}

/--
Request bounded cleanup after Client initialization has failed. Only an
authoritative successful close permits an owner-free result; every other
observation carries the exact cleanup capability.
-/
private def cleanupFailedInitialization
    (cause : InitializationFailure)
    (channel : Temporal.Transport.SharedChannel Grpc.Client.Connection)
    (hooks : CreationHooks) : IO Error := do
  let owner := cleanupOwner channel
  let observed : Except IO.Error Temporal.Transport.CloseObservation ← try
    hooks.beforeInitializationCleanup
    pure (Except.ok (← owner.closeWithin
      hooks.initializationCleanupBudgetMilliseconds))
  catch error =>
    pure (Except.error error)
  match observed with
  | Except.ok (.settled (Except.ok ())) => pure (.initialization cause)
  | Except.ok (.settled (Except.error error)) =>
      pure (.initializationCleanup cause (.terminal error) owner)
  | Except.ok .stillClosing =>
      pure (.initializationCleanup cause .stillClosing owner)
  | Except.ok .needsDriver =>
      pure (.initializationCleanup cause .needsDriver owner)
  | Except.error _ =>
      pure (.initializationCleanup cause .raised owner)

/--
Resolve access once, validate Client defaults before channel allocation, create
one reconnecting channel, and initialize the high-level Client through its
namespace-identity probe. Test hooks retain the same ownership transitions as
production construction.
-/
def createWithHooks
    (provider : AccessProvider)
    (hooks : CreationHooks)
    (requestIds : Temporal.Client.RequestIdGenerator :=
      Temporal.Client.RequestIdGenerator.random)
    (startEffects : Temporal.ExactStart.Effects :=
      Temporal.Client.defaultStartEffects)
    (plugins : Array Plugin := #[]) :
    IO (Except Error Owner) := do
  unless validPlugins plugins do
    return .error .invalidPlugins
  let accessResult : Except String Access ← try
    provider
  catch _ =>
    pure (Except.error
      "the Temporal Client access provider raised unexpectedly")
  let providedAccess ← match accessResult with
    | Except.ok access => pure access
    | Except.error detail => return .error (.access detail)
  let access ← match configureAccess plugins providedAccess with
    | .ok access => pure access
    | .error error => return .error error
  let clientConfig := access.clientConfig
  match Temporal.Client.Config.validate clientConfig with
  | Except.error error =>
      return .error (.initialization (.client error))
  | Except.ok () => pure ()
  let configuration ← match refinedConfiguration access with
    | Except.ok configuration => pure configuration
    | Except.error error => return .error error
  let channelResult : Except IO.Error
      (Temporal.Transport.SharedChannel Grpc.Client.Connection) ← try
    pure (Except.ok (← hooks.createChannel configuration))
  catch error =>
    pure (Except.error error)
  let channel ← match channelResult with
    | Except.ok channel => pure channel
    | Except.error _ =>
        return .error (.initialization .channelCreation)
  let workflowClient :=
    (Temporal.WorkflowClient.Client.ofSharedChannel channel).withRpcRetryPolicy
      access.rpcRetryPolicy access.deadline
  let initialized : Except IO.Error
      (Except Temporal.Client.Error Temporal.Client.Client) ← try
    let interceptors := plugins.flatMap (fun plugin => plugin.interceptors)
    pure (Except.ok (← Temporal.Client.Client.createWithNamespaceProbe
      workflowClient clientConfig requestIds
      (hooks.probeNamespaceIdentity workflowClient) startEffects interceptors))
  catch error =>
    pure (Except.error error)
  let client ← match initialized with
    | Except.ok (Except.ok client) => pure client
    | Except.ok (Except.error error) =>
        return .error (← cleanupFailedInitialization
          (.client error) channel hooks)
    | Except.error _ =>
        return .error (← cleanupFailedInitialization
          .namespaceProbeRaised channel hooks)
  pure (.ok {
    client
    service := workflowClient.service
    config := clientConfig
    endpointIdentity := configuration.endpoint.canonicalIdentity
    maxSendMessageBytes := configuration.maxSendMessageBytes
    maxReceiveMessageBytes := configuration.maxReceiveMessageBytes
    pluginNames := plugins.map (fun plugin => plugin.name)
    channel
  })

/-- Production Client connection acquisition. -/
def create
    (provider : AccessProvider)
    (requestIds : Temporal.Client.RequestIdGenerator :=
      Temporal.Client.RequestIdGenerator.random)
    (startEffects : Temporal.ExactStart.Effects :=
      Temporal.Client.defaultStartEffects)
    (plugins : Array Plugin := #[]) :
    IO (Except Error Owner) :=
  createWithHooks provider {} requestIds startEffects plugins

end Temporal.Client.Connection
