module

public import Temporal.Identifiers
public import Temporal.Client.Client
public import Temporal.Client.WorkflowClient
public import Temporal.Worker.Client
public import Temporal.Worker.WorkerCommandPoller

public section

/-!
# Worker connection owner

At startup a host resolves where and as whom this process talks to Temporal —
endpoint, namespace, task queue, and per-call credentials — through a
caller-supplied `AccessProvider`.  This module performs that exchange and
creates two lazy, exactly-owned shared channels for the process: workflow
mutation/recovery and the process-lifetime worker must be able to retire
independently.

## Task-queue policy

`Access.taskQueuePolicy` selects how the polled queue is derived from the
provider's queue.  The default `.shared` policy polls exactly the provider's
queue, so any number of worker processes can serve one queue — Temporal's
standard worker deployment model.  The opt-in `.processPrivate` policy
appends a fresh, internally generated UUIDv4 to the queue base on every
acquisition, so no other process — including a restart of this one — ever
polls work scheduled onto this process's queue.  For a non-sticky runtime
that replays complete histories, a process-private queue provides replay
isolation across process restarts: work scheduled onto one process's queue is
never picked up by a later process running a different workflow interpreter,
and instead fails visibly through its schedule-to-start timeout.

Every acquisition mints a fresh UUIDv4 worker identity under either policy.

## The two provider seams

Connection configuration and credential rotation are deliberately separate
seams.  The `AccessProvider` supplies *where and as whom* — endpoint,
namespace, task queue, deadline, and message ceilings — and is consulted once
per acquisition; those identities are pinned for the life of the returned owner
and the provider is never re-invoked.  Rotating credential material must not
be fetched there: it flows through
`Grpc.CallCredentials.ofProvider` inside `Access.credentials`,
which the transport re-invokes on every call, so each rebuilt connection
generation — the lazy channel reconnects on its next RPC after a
transport-liveness failure — automatically presents current material without
re-running the access exchange.

TLS is selected by the provider's endpoint scheme: an `https` endpoint uses
the transport's production trust-anchor loading; `http` stays plaintext.
-/

namespace Temporal.Worker.Connection

def maximumTaskQueueBytes : Nat := 1000

/-- Worker identity prefix; the process-unique UUIDv4 suffix is appended. -/
def identityPrefix : String := "temporal-lean-worker-"

/--
How one acquisition derives the polled task queue from `Access.taskQueue`.

* `.shared` (default): poll exactly the provider's queue.  Any number of
  workers may share it; work scheduled by other clients and SDKs on that
  queue is served by this worker.
* `.processPrivate`: append a fresh, internally generated UUIDv4 per
  acquisition, giving this process a queue no other process will ever poll.
  Useful as replay isolation across process restarts for a non-sticky
  runtime whose host schedules work onto its own process's queue.
-/
inductive TaskQueuePolicy where
  | shared
  | processPrivate
deriving BEq, DecidableEq, Repr

/--
The complete connection material one acquisition needs.  `taskQueue` is the
queue this worker serves; `taskQueuePolicy` selects whether the owner polls
it directly (the default) or derives a fresh process-private queue from it.
The message ceilings become the exact limits on both owned transport channels.
-/
structure Access where
  /-- `http[s]://host[:port]` endpoint text, parsed with the SDK policy. -/
  address : String
  temporalNamespace : String
  taskQueue : String
  taskQueuePolicy : TaskQueuePolicy := .shared
  credentials : Grpc.CallCredentials := .anonymous
  deadline : Grpc.RpcDeadline := .default
  /-- Maximum uncompressed bytes accepted for one outbound request message. -/
  maxSendMessageBytes : Nat := Grpc.defaultMaxMessageBytes
  /-- Maximum bytes accepted for one inbound response message. -/
  maxReceiveMessageBytes : Nat := Grpc.defaultMaxMessageBytes

/--
Caller-supplied acquisition effect resolving the connection configuration —
consulted exactly once per acquisition and never re-invoked.  Expiring
per-call credentials do not belong here: express them through
`Grpc.CallCredentials.ofProvider` in `Access.credentials`,
which the transport consults on every call.
-/
abbrev AccessProvider := IO (Except String Access)

/-- Deterministic construction seams with production-equivalent defaults. -/
structure CreationHooks where
  createChannel :
    Grpc.ManagedChannel.Config →
      IO (Grpc.ManagedChannel Grpc.Client.Connection) :=
    Grpc.ManagedChannel.create
  initializationCleanupBudgetMilliseconds : Nat :=
    Grpc.productionCloseBudgetMilliseconds
  beforeWorkerChannelCreation : IO Unit := pure ()
  beforeInitializationCleanup : IO Unit := pure ()

/-- Terminal channel provenance for a fully constructed connection owner. -/
inductive ConnectionCloseError where
  | workflow (error : Grpc.CloseError)
  | worker (error : Grpc.CloseError)
deriving BEq, DecidableEq, Repr

namespace ConnectionCloseError

def render : ConnectionCloseError → String
  | .workflow error => s!"Temporal workflow channel close failed: {error}"
  | .worker error => s!"Temporal worker channel close failed: {error}"

end ConnectionCloseError

instance : ToString ConnectionCloseError := ⟨ConnectionCloseError.render⟩

/--
One bounded observation of both independently-owned Temporal channels.
Nonterminal observations are structural and never flattened into a transport
error: `needsDriver` retains unpublished driver debt, while `stillClosing`
proves at least one exact channel generation remains owned by a published
close task or by one starter's structural publication obligation. The
enclosing owner remains the supervisor for both channels.
-/
inductive ConnectionCloseObservation where
  | settled (result : Except ConnectionCloseError Unit)
  | stillClosing
  | needsDriver
deriving Repr

/--
Why compensating close of the partial workflow channel did not settle.  The
exact `InitializationCleanupOwner` accompanies every constructor result of
this shape, including a raised observation boundary.
-/
inductive InitializationCleanupFailure where
  | terminal (error : Grpc.CloseError)
  | stillClosing
  | needsDriver
  | raised
deriving BEq, DecidableEq, Repr

/--
The exact partial workflow-channel owner retained when construction of the
second channel fails and the first compensating close does not settle.  Its
only effects are bounded observation and idempotent join of that same close
generation.
-/
structure InitializationCleanupOwner where
  closeWithin : Nat → IO Grpc.CloseObservation
  close : IO (Except Grpc.CloseError Unit)

instance : Repr InitializationCleanupOwner where
  reprPrec _ _ := Std.Format.text "[retained Temporal initialization owner]"

inductive Error where
  | access (detail : String)
  | invalidAddress
  | invalidNamespace
  | invalidTaskQueue
  | entropy
  | initialization
  | initializationCleanup
      (failure : InitializationCleanupFailure)
      (owner : InitializationCleanupOwner)
deriving Repr

/--
Local ownership provenance for a failed connection acquisition.  Every error
except `initializationCleanup` is returned before a local channel owner exists,
or after the only partially-created channel has closed successfully.  A failed
initialization close carries the exact partial owner; callers must retain it
and refuse a fresh acquisition until that close succeeds.
-/
inductive FailedAcquisitionOwnership where
  | ownerFree
  | cleanupUncertain
deriving BEq, DecidableEq, Repr

namespace Error

def failedAcquisitionOwnership : Error → FailedAcquisitionOwnership
  | .initializationCleanup _ _ => .cleanupUncertain
  | _ => .ownerFree

end Error

structure Owner where
  service : Temporal.WorkflowClient.Service
  workerService : Temporal.WorkerClient.Service
  temporalNamespace : String
  /--
  Canonical scheme/host/effective-port identity retained for durable workflow
  recovery. It contains no credential material.
  -/
  endpointIdentity : String
  taskQueue : String
  identity : String
  /-- Process-shared routing for server commands targeting active Activities. -/
  workerCommands : Temporal.Worker.WorkerCommands.Registry
  /-- Shared system Nexus poller lifecycle for this connection and namespace. -/
  workerCommandPoller : Temporal.Worker.WorkerCommandPoller.Manager
  /-- Actual outbound request-message ceiling applied to both owned channels. -/
  maxSendMessageBytes : Nat
  private workflowChannel :
    Grpc.ManagedChannel Grpc.Client.Connection
  /--
  The long-lived worker generation is intentionally isolated from workflow
  mutation/recovery generations. Retiring either channel can therefore join
  its own exact leases without waiting for the process-lifetime lease on the
  other channel.
  -/
  private workerChannel :
    Grpc.ManagedChannel Grpc.Client.Connection
  close :
    IO (Except Grpc.CloseError Unit)

/-- Construction controls for a high-level Client façade over the Worker's
already-owned workflow channel. -/
structure ClientFacadeOptions where
  requestIds : Temporal.Client.RequestIdGenerator :=
    Temporal.Client.RequestIdGenerator.random
  startEffects : Temporal.ExactStart.Effects :=
    Temporal.Client.defaultStartEffects
  interceptors : Array Temporal.ClientInterceptor.Interceptor := #[]

/-- A typed Client and the immutable namespace identity proved while creating it. -/
structure ClientFacade where
  client : Temporal.Client.Client
  namespaceIdentity : String

private def observeRequestedUntil
    (channel : Grpc.ManagedChannel Grpc.Client.Connection)
    (deadline : Nat)
    (requested : Grpc.CloseObservation) :
    IO Grpc.CloseObservation :=
  match requested with
  | .stillClosing => channel.awaitCloseUntil deadline
  | .settled result => pure (.settled result)
  | .needsDriver => pure .needsDriver

private def aggregateClose
    (workflow worker : Grpc.CloseObservation) :
    ConnectionCloseObservation :=
  match workflow, worker with
  | .needsDriver, _ | _, .needsDriver => .needsDriver
  | .stillClosing, _ | _, .stillClosing => .stillClosing
  | .settled (.error error), .settled _ =>
      .settled (.error (.workflow error))
  | .settled (.ok ()), .settled (.error error) =>
      .settled (.error (.worker error))
  | .settled (.ok ()), .settled (.ok ()) => .settled (.ok ())

/--
Request both independent close generations before awaiting either, then
observe them against the same absolute monotonic deadline. Every channel is
observed even when its peer has already failed; nonterminal custody dominates
terminal errors, and a workflow terminal error precedes a worker terminal
error once both have settled.
-/
def Owner.closeUntil (owner : Owner) (deadline : Nat) :
    IO ConnectionCloseObservation := do
  let workflowRequested ← owner.workflowChannel.requestClose
  let workerRequested ← owner.workerChannel.requestClose
  let workflow ←
    observeRequestedUntil owner.workflowChannel deadline workflowRequested
  let worker ←
    observeRequestedUntil owner.workerChannel deadline workerRequested
  pure (aggregateClose workflow worker)

/--
Observe close for one relative budget. The absolute deadline is captured
before either request, so request/allocation overhead consumes that same
budget rather than granting a fresh interval to either channel.
-/
def Owner.closeWithin (owner : Owner) (milliseconds : Nat) :
    IO ConnectionCloseObservation := do
  let startedAt ← IO.monoMsNow
  owner.closeUntil (startedAt + milliseconds)

/-- Production bounded close using the shared transport observation budget. -/
def Owner.closeBounded (owner : Owner) : IO ConnectionCloseObservation :=
  owner.closeWithin Grpc.productionCloseBudgetMilliseconds

/--
Run a compound WorkflowService action on one exact retained connection
generation. This is a method rather than a polymorphic structure field so the
resource owner remains universe-small and can itself be returned through IO.
-/
def Owner.withWorkflowGeneration
    (owner : Owner)
    (action : Temporal.WorkflowClient.Service → IO Result) :
    IO (Except Grpc.CallError Result) :=
  let client :=
    Temporal.WorkflowClient.Client.ofManagedChannel owner.workflowChannel
  client.withServiceGeneration action

/--
Create a namespace-pinned high-level Client over the Worker's existing private
workflow channel. This performs the initial namespace probe but allocates no
channel and leaves the long-lived worker channel untouched.
-/
def Owner.clientFacade
    (owner : Owner)
    (options : ClientFacadeOptions := {}) :
    IO (Except Temporal.Client.Error ClientFacade) := do
  let wire :=
    Temporal.WorkflowClient.Client.ofManagedChannel owner.workflowChannel
  let config : Temporal.Client.Config := {
    temporalNamespace := owner.temporalNamespace
    defaultTaskQueue := owner.taskQueue
    identity := owner.identity
    externalStorage := none
  }
  match ← Temporal.Client.Client.create wire config options.requestIds
      options.startEffects options.interceptors with
  | .error error => pure (.error error)
  | .ok client =>
      let some namespaceIdentity := client.namespaceIdentity?
        | return .error (.exactStart .invalidNamespaceResponse)
      pure (.ok { client, namespaceIdentity })

/--
Run the complete worker owner on one exact retained connection generation.
The worker keeps this callback alive until its pollers and every accepted
activity owner have joined, so no task-token capability outlives the
generation lease.
-/
def Owner.withWorkerGeneration
    (owner : Owner)
    (action : Temporal.WorkerClient.Service → IO Result) :
    IO (Except Grpc.CallError Result) :=
  let client :=
    Temporal.WorkerClient.Client.ofManagedChannel owner.workerChannel
  client.withServiceGeneration action

private def processNonce : IO (Except Error String) := do
  try
    pure (.ok (← Temporal.Identifiers.randomUuidV4))
  catch _ =>
    pure (.error .entropy)

private def refinedConfiguration
    (access : Access) :
    Except Error Grpc.ManagedChannel.Config := do
  let endpoint ← match Grpc.Endpoint.parse access.address with
    | .ok endpoint => pure endpoint
    | .error _ => throw .invalidAddress
  pure {
    endpoint
    credentials := access.credentials
    deadline := access.deadline
    maxSendMessageBytes := access.maxSendMessageBytes
    maxReceiveMessageBytes := access.maxReceiveMessageBytes
  }

/--
Acquire connection settings once and construct the process-unique lazy
channels.  No Temporal socket is opened until the first RPC on its respective
owner.
-/
def createWithHooks
    (provider : AccessProvider)
    (hooks : CreationHooks) :
    IO (Except Error Owner) := do
  let accessResult : Except String Access ← try
    provider
  catch _ =>
    pure (.error "the Temporal credentials provider raised unexpectedly")
  let access ← match accessResult with
    | .ok access => pure access
    | .error detail => return .error (.access detail)
  unless Temporal.Identifiers.isSafeNonBlank access.temporalNamespace do
    return .error .invalidNamespace
  unless Temporal.Identifiers.isSafeNonBlank access.taskQueue do
    return .error .invalidTaskQueue
  let nonce ← match ← processNonce with
    | .ok nonce => pure nonce
    | .error error => return .error error
  let taskQueue :=
    match access.taskQueuePolicy with
    | .shared => access.taskQueue
    | .processPrivate => access.taskQueue ++ "-" ++ nonce
  if taskQueue.toUTF8.size > maximumTaskQueueBytes then
    return .error .invalidTaskQueue
  let configuration ← match refinedConfiguration access with
    | .ok configuration => pure configuration
    | .error error => return .error error
  let workerCommandsResult : Except IO.Error
      (Temporal.Worker.WorkerCommands.Registry ×
        Temporal.Worker.WorkerCommandPoller.Seed) ← try
    pure (Except.ok (
      ← Temporal.Worker.WorkerCommands.Registry.create,
      ← Temporal.Worker.WorkerCommandPoller.Seed.create))
  catch error =>
    pure (Except.error error)
  let Except.ok (workerCommands, workerCommandPollerSeed) := workerCommandsResult
    | return .error .initialization
  let workflowChannelResult : Except IO.Error
      (Grpc.ManagedChannel Grpc.Client.Connection) ←
    try
      pure (Except.ok (← hooks.createChannel configuration))
    catch failure =>
      pure (Except.error failure)
  match workflowChannelResult with
  | .error _ => pure (.error .initialization)
  | .ok workflowChannel =>
      let workerChannelResult : Except IO.Error
          (Grpc.ManagedChannel Grpc.Client.Connection) ←
        try
          hooks.beforeWorkerChannelCreation
          pure (Except.ok (← hooks.createChannel configuration))
        catch failure =>
          pure (Except.error failure)
      let workerChannel ← match workerChannelResult with
        | .ok channel => pure channel
        | .error _ =>
            let cleanupOwner : InitializationCleanupOwner := {
              closeWithin := fun milliseconds =>
                workflowChannel.closeWithin milliseconds
              close :=
                Grpc.ManagedChannel.close workflowChannel
            }
            let closed : Except IO.Error
                Grpc.CloseObservation ← try
              hooks.beforeInitializationCleanup
              pure (Except.ok (← cleanupOwner.closeWithin
                hooks.initializationCleanupBudgetMilliseconds))
            catch error =>
              pure (Except.error error)
            match closed with
            | .ok (.settled (.ok ())) => return .error .initialization
            | .ok (.settled (.error error)) =>
                return .error (.initializationCleanup
                  (.terminal error) cleanupOwner)
            | .ok .stillClosing =>
                return .error (.initializationCleanup
                  .stillClosing cleanupOwner)
            | .ok .needsDriver =>
                return .error (.initializationCleanup
                  .needsDriver cleanupOwner)
            | .error _ =>
                return .error
                  (.initializationCleanup .raised cleanupOwner)
      let workflowClient :=
        Temporal.WorkflowClient.Client.ofManagedChannel workflowChannel
      let workerClient :=
        Temporal.WorkerClient.Client.ofManagedChannel workerChannel
      let workerCommandPoller := workerCommandPollerSeed.bind
        workerClient.service access.temporalNamespace
        (identityPrefix ++ nonce) (identityPrefix ++ nonce) workerCommands
      pure (.ok {
        service := workflowClient.service
        workerService := workerClient.service
        temporalNamespace := access.temporalNamespace
        endpointIdentity := configuration.endpoint.canonicalIdentity
        taskQueue
        identity := identityPrefix ++ nonce
        workerCommands
        workerCommandPoller
        maxSendMessageBytes := configuration.maxSendMessageBytes
        workflowChannel
        workerChannel
        close := do
          -- Publish both independent close requests before joining either.
          -- A joining close can recover any needs-driver result, while neither
          -- channel remains accepting behind a blocked peer.
          discard <|
            Grpc.ManagedChannel.requestClose workflowChannel
          discard <|
            Grpc.ManagedChannel.requestClose workerChannel
          let workflowResult ←
            Grpc.ManagedChannel.close workflowChannel
          let workerResult ←
            Grpc.ManagedChannel.close workerChannel
          match workflowResult with
          | .error error => pure (.error error)
          | .ok () => pure workerResult
      })

def create (provider : AccessProvider) : IO (Except Error Owner) :=
  createWithHooks provider {}

end Temporal.Worker.Connection
