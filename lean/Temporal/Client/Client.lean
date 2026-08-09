import Temporal.Client.ExactStart
import Temporal.Client.WorkflowHandle

/-!
# High-level Temporal Client façade

This module builds typed Workflow start and execute operations on the existing
`WorkflowClient`, `ExactStart`, and `WorkflowHandle` layers.  It owns no socket,
channel, or reconnect loop.  Production construction probes the configured
namespace identity and then delegates every compound exact-start attempt to
the existing generation-scoped service owner.

The façade owns start and result retrieval, while the exact-run handles it
returns also provide typed lifecycle interactions and Query operations.
Update requires an additional protocol and correlation surface and does not
belong to this slice.
-/

namespace Temporal.Client

abbrev WireClient := Temporal.WorkflowClient.Client
abbrev Service := Temporal.WorkflowClient.Service
abbrev StartRequest := Temporal.WorkflowClient.StartRequest
abbrev ClientError := Temporal.WorkflowClient.Error

inductive Field where
  | temporalNamespace
  | defaultTaskQueue
  | identity
  | workflowType
  | workflowId
  | taskQueue
  | requestId
deriving BEq, DecidableEq, Repr

inductive Error where
  | invalidField (field : Field) (value : String)
  | requestIdGeneration
  | exactStart (error : ClientError)
  | handle (error : Temporal.WorkflowHandle.Error)
deriving Repr

structure Config where
  temporalNamespace : String
  defaultTaskQueue : String
  identity : String
deriving BEq, Repr

namespace Config

private def validateField
    (field : Field) (value : String) : Except Error Unit := do
  unless Temporal.Identifiers.isSafeNonBlank value do
    throw (.invalidField field value)

def validate (config : Config) : Except Error Unit := do
  validateField .temporalNamespace config.temporalNamespace
  validateField .defaultTaskQueue config.defaultTaskQueue
  validateField .identity config.identity

end Config

/-- The injected request-ID source is invoked exactly once per logical Start. -/
structure RequestIdGenerator where
  next : IO String

namespace RequestIdGenerator

def random : RequestIdGenerator :=
  { next := Temporal.Identifiers.randomUuidV4 }

end RequestIdGenerator

def defaultStartEffects : Temporal.ExactStart.Effects := {
  sleepMs := fun milliseconds => IO.sleep (UInt32.ofNat milliseconds)
}

/-- Typed Workflow name and payload conversion contract. -/
structure WorkflowDefinition (Input Result : Type) where
  name : String
  inputCodec : Temporal.Payloads.Codec Input
  resultCodec : Temporal.Payloads.Codec Result

/--
Options whose exact-start-safe policies are not caller-configurable.  Every
request uses `REJECT_DUPLICATE` and `FAIL`; allowing `USE_EXISTING` here would
invalidate the ownership proof returned by `ExactStart`.
-/
structure WorkflowOptions where
  workflowId : String
  taskQueue : Option String := none
deriving BEq, Repr

inductive StartResult (Result : Type) where
  | confirmed (handle : Temporal.WorkflowHandle.Handle Result)
  /-- The exact immutable request remains the caller's replay custody. -/
  | uncertain (request : StartRequest)

inductive ExecuteResult (Result : Type) where
  | finished (outcome : Temporal.WorkflowHandle.Outcome Result)
  /-- Result polling never starts when Start ownership remains uncertain. -/
  | uncertainStart (request : StartRequest)

structure Client where
  private mk ::
  config : Config
  private service : Service
  private startOwner :
    StartRequest →
      IO (Except ClientError Temporal.ExactStart.StartOwnership)
  private requestIds : RequestIdGenerator

private def trustedScope
    (service : Service) (temporalNamespace : String) :
    Temporal.ExactStart.Scope := {
  temporalNamespace
  run := fun action => action service
}

private def productionScope
    (client : WireClient)
    (temporalNamespace expectedNamespaceIdentity : String) :
    Temporal.ExactStart.Scope := {
  temporalNamespace
  run := fun action => do
    match ← client.withServiceGeneration fun service => do
      match ← service.namespaceIdentity temporalNamespace with
      | .error error => pure (.error error)
      | .ok observed =>
          if observed == expectedNamespaceIdentity then
            action service
          else
            pure (.error .invalidNamespaceResponse)
    with
    | .ok result => pure result
    | .error error => pure (.error (.transport error))
}

namespace Client

/-- Trusted fake-service constructor used by deterministic adapters/tests. -/
def ofService
    (service : Service)
    (config : Config)
    (requestIds : RequestIdGenerator)
    (startEffects : Temporal.ExactStart.Effects := defaultStartEffects) :
    Except Error Client := do
  config.validate
  let scope := trustedScope service config.temporalNamespace
  pure (.mk config service
    (fun request => Temporal.ExactStart.startWithOwnership
      scope startEffects .plain request)
    requestIds)

/--
Create a production façade over an existing low-level client.  The namespace
is probed once, then every exact-start generation must observe the same
immutable namespace identity before it may issue an RPC.
-/
def create
    (client : WireClient)
    (config : Config)
    (requestIds : RequestIdGenerator)
    (startEffects : Temporal.ExactStart.Effects := defaultStartEffects) :
    IO (Except Error Client) := do
  match config.validate with
  | .error error => return .error error
  | .ok () => pure ()
  let namespaceIdentity ← match ←
      client.service.namespaceIdentity config.temporalNamespace with
    | .ok identity => pure identity
    | .error error => return .error (.exactStart error)
  let scope :=
    productionScope client config.temporalNamespace namespaceIdentity
  pure (.ok (.mk config client.service
    (fun request => Temporal.ExactStart.startWithOwnership
      scope startEffects .plain request)
    requestIds))

private def validateStart
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (options : WorkflowOptions) : Except Error String := do
  Config.validateField .workflowType workflow.name
  Config.validateField .workflowId options.workflowId
  let taskQueue := options.taskQueue.getD client.config.defaultTaskQueue
  Config.validateField .taskQueue taskQueue
  pure taskQueue

private def nextRequestId (client : Client) : IO (Except Error String) := do
  let generated : Except Error String ← try
    pure (.ok (← client.requestIds.next) : Except Error String)
  catch _ =>
    pure (.error .requestIdGeneration : Except Error String)
  match generated with
  | .error error => pure (.error error)
  | .ok requestId =>
      match Config.validateField .requestId requestId with
      | .ok () => pure (.ok requestId)
      | .error error => pure (.error error)

private def startRequest
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (options : WorkflowOptions)
    (taskQueue requestId : String)
    (input : Input) : StartRequest := {
  «namespace» := client.config.temporalNamespace
  workflow_id := options.workflowId
  workflow_type := some { name := workflow.name }
  task_queue := some {
    name := taskQueue
    kind := Temporal.Proto.taskQueueKindNormal
    normal_name := ""
  }
  input := some (workflow.inputCodec.encode input)
  identity := client.config.identity
  request_id := requestId
  workflow_id_reuse_policy := Temporal.Proto.workflowIdReuseRejectDuplicate
  workflow_id_conflict_policy := Temporal.Proto.workflowIdConflictFail
  -- Eager Start transfers a Workflow Task lease in the Start response. Keep
  -- it disabled until that lease is handed directly to the Worker runtime.
  request_eager_execution := false
}

/--
Start one typed Workflow through the exact-start ownership proof.  An
ambiguous Start is a successful custody transfer containing the immutable
request, not a fabricated handle and not an ordinary transport error.
-/
def startWorkflow
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (input : Input)
    (options : WorkflowOptions) :
    IO (Except Error (StartResult Result)) := do
  let taskQueue ← match client.validateStart workflow options with
    | .ok value => pure value
    | .error error => return .error error
  let requestId ← match ← client.nextRequestId with
    | .ok value => pure value
    | .error error => return .error error
  let request := client.startRequest workflow options taskQueue requestId input
  match ← client.startOwner request with
  | .error error => pure (.error (.exactStart error))
  | .ok (.uncertain retained) => pure (.ok (.uncertain retained))
  | .ok (.confirmed chain) =>
      match Temporal.WorkflowHandle.Identity.ofExecution
          client.config.temporalNamespace chain.current with
      | .error error => pure (.error (.handle error))
      | .ok identity =>
          pure (.ok (.confirmed <|
            Temporal.WorkflowHandle.Handle.ofService
              client.service identity workflow.resultCodec
              client.config.identity))

/--
Obtain a typed handle for an already-known exact run in this Client's
namespace.  No RPC is issued; the configured client identity is retained for
later lifecycle requests.
-/
def getWorkflowHandle
    (client : Client)
    (workflowId runId : String)
    (resultCodec : Temporal.Payloads.Codec Result) :
    Except Error (Temporal.WorkflowHandle.Handle Result) := do
  let identity ← match Temporal.WorkflowHandle.Identity.create
      client.config.temporalNamespace workflowId runId with
    | .ok identity => pure identity
    | .error error => throw (.handle error)
  pure <| Temporal.WorkflowHandle.Handle.ofService
    client.service identity resultCodec client.config.identity

/-- Exact Start followed by cancellable, codec-based close-result retrieval. -/
def executeWorkflow
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (input : Input)
    (options : WorkflowOptions)
    (cancellation : Temporal.Cancellation)
    (resultOptions : Temporal.WorkflowHandle.ResultOptions := {}) :
    IO (Except Error (ExecuteResult Result)) := do
  match ← client.startWorkflow workflow input options with
  | .error error => pure (.error error)
  | .ok (.uncertain request) => pure (.ok (.uncertainStart request))
  | .ok (.confirmed handle) =>
      match ← handle.result cancellation resultOptions with
      | .ok outcome => pure (.ok (.finished outcome))
      | .error error => pure (.error (.handle error))

end Client

end Temporal.Client
