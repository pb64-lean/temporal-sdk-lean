import Temporal.Client.ExactStart
import Temporal.Client.WorkflowHandle

/-!
# High-level Temporal Client façade

This module builds typed Workflow start and execute operations on the existing
`WorkflowClient`, `ExactStart`, and `WorkflowHandle` layers.  It owns no socket,
channel, or reconnect loop.  Production construction probes the configured
namespace identity and then delegates every compound exact-start attempt to
the existing generation-scoped service owner.

The façade owns start, result retrieval, and bounded visibility listing/count,
while the exact-run handles it returns also provide typed lifecycle
interactions, Query operations, and correlated Workflow Update
start/poll/execute operations.
-/

namespace Temporal.Client

abbrev WireClient := Temporal.WorkflowClient.Client
abbrev Service := Temporal.WorkflowClient.Service
abbrev StartRequest := Temporal.WorkflowClient.StartRequest
abbrev ClientError := Temporal.WorkflowClient.Error
abbrev WorkflowExecutionInfo := Temporal.WorkflowClient.WorkflowExecutionInfo
abbrev ListWorkflowExecutionsResponse :=
  Temporal.WorkflowClient.ListResponse
abbrev CountWorkflowExecutionsResponse :=
  Temporal.WorkflowClient.CountResponse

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
  | invalidVisibilityPageSize (pageSize : Nat)
  | invalidVisibilityPageLimit (maximumPages : Nat)
  | visibilityPageLimitExceeded (maximumPages : Nat)
  | visibility (error : ClientError)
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

/-- Options shared by one page of the Workflow visibility listing API. -/
structure WorkflowListPageOptions where
  /-- Temporal Visibility Query Language expression; empty means all executions. -/
  query : String := ""
  /-- Maximum executions requested; zero selects the server's default. -/
  pageSize : Nat := 0
deriving BEq, Repr

/--
Options for collecting a Workflow visibility listing in memory. The page bound
prevents a malformed or continually-changing server cursor from causing an
unbounded RPC loop.
-/
structure WorkflowListOptions extends WorkflowListPageOptions where
  maximumPages : Nat := 1024
deriving BEq, Repr

/-- Largest positive page size representable by the canonical API request. -/
def maximumWorkflowListPageSize : Nat := 2_147_483_647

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

private def visibilityPageSize
    (pageSize : Nat) : Except Error Int32 := do
  if maximumWorkflowListPageSize < pageSize then
    throw (.invalidVisibilityPageSize pageSize)
  pure (Int32.ofInt (Int.ofNat pageSize))

/--
Fetch one Workflow visibility page. The continuation token is an opaque server
capability and is copied into the canonical request byte-for-byte. The returned
canonical response retains every current and future `WorkflowExecutionInfo`
field generated from the pinned Temporal API.
-/
def listWorkflowExecutionsPage
    (client : Client)
    (cancellation : Temporal.Cancellation)
    (options : WorkflowListPageOptions := {})
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error ListWorkflowExecutionsResponse) := do
  let pageSize ← match visibilityPageSize options.pageSize with
    | .ok pageSize => pure pageSize
    | .error error => return .error error
  match ← client.service.listWorkflowExecutions cancellation {
      «namespace» := client.config.temporalNamespace
      page_size := pageSize
      next_page_token := nextPageToken
      query := options.query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.visibility error))

private partial def collectWorkflowExecutionPages
    (client : Client)
    (cancellation : Temporal.Cancellation)
    (options : WorkflowListOptions)
    (nextPageToken : ByteArray)
    (pagesFetched : Nat)
    (accumulated : Array WorkflowExecutionInfo) :
    IO (Except Error (Array WorkflowExecutionInfo)) := do
  let pageOptions : WorkflowListPageOptions := {
    query := options.query
    pageSize := options.pageSize
  }
  let response ← match ← client.listWorkflowExecutionsPage
      cancellation pageOptions nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.executions
  if response.next_page_token.isEmpty then
    pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.visibilityPageLimitExceeded options.maximumPages))
  else
    collectWorkflowExecutionPages client cancellation options
      response.next_page_token (pagesFetched + 1) accumulated

/--
Collect all Workflow executions matching a visibility query. Listing is
eventually consistent on the Temporal service. At most `maximumPages` RPCs are
issued, and the same caller-owned cancellation capability owns every page.
-/
def listWorkflowExecutions
    (client : Client)
    (cancellation : Temporal.Cancellation)
    (options : WorkflowListOptions := {}) :
    IO (Except Error (Array WorkflowExecutionInfo)) := do
  if options.maximumPages = 0 then
    return .error (.invalidVisibilityPageLimit options.maximumPages)
  match visibilityPageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ =>
      collectWorkflowExecutionPages client cancellation options
        ByteArray.empty 0 #[]

/--
Count Workflow executions matching a visibility query. The canonical response
is returned intact, including grouped counts and their canonical Payloads.
Ungrouped counts and each group count are approximate. For a grouped query,
the response can omit groups, so its `count` can be smaller than the total
number of matching executions.
-/
def countWorkflowExecutions
    (client : Client)
    (cancellation : Temporal.Cancellation)
    (query : String := "") :
    IO (Except Error CountWorkflowExecutionsResponse) := do
  match ← client.service.countWorkflowExecutions cancellation {
      «namespace» := client.config.temporalNamespace
      query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.visibility error))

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
