import Temporal.Identifiers
import Temporal.Worker.LocalActivity
import Temporal.Worker.Runtime
import Temporal.Workflow.API
import Temporal.Workflow.TaskFailure

/-!
# Live Workflow Engine adapter

This module connects the pure replay Engine to the Worker runtime's typed
handler seam.  The Worker continues to own task tokens, pagination, retries,
identity, and RPC settlement; this adapter owns only deterministic execution
and conversion of its typed failures into Workflow Task failure semantics.
-/

namespace Temporal.Worker.WorkflowEngine

abbrev WorkflowTaskHandler := Temporal.Worker.Runtime.WorkflowTaskHandler
abbrev WorkflowReply := Temporal.Worker.Runtime.WorkflowReply
abbrev TaskFailure := Temporal.Workflow.TaskFailure.TaskFailure

structure Config (State FrontendError : Type) where
  temporalNamespace : String
  frontend : Temporal.Workflow.Engine.Frontend State FrontendError
  /-- Worker-owned execution for live Local Activity suspensions. -/
  localActivities : Option Temporal.Worker.LocalActivity.BatchExecutor := none

private def fallbackFailure (detail : String) : TaskFailure := {
  kind := .handler
  detail
  failure := { «message» := detail }
}

private def classify [Repr FrontendError]
    (error : Temporal.Workflow.Engine.Error FrontendError) : TaskFailure :=
  match Temporal.Workflow.TaskFailure.ofEngineError error with
  | .ok failure => failure
  | .error conversionError =>
      fallbackFailure
        s!"Workflow Engine failure conversion failed: {repr conversionError}"

private def workflowReply
    (result : Temporal.Workflow.Engine.Result State) : WorkflowReply := {
  commands := result.completion.commands
  messages := result.completion.messages
  coreUsedFlags := result.completion.coreUsedFlags
  queryResults := result.completion.queryResults
  legacyQueryResult := result.completion.legacyQueryResult
  forceCreateNewWorkflowTask :=
    result.completion.forceCreateNewWorkflowTask
}

private def localActivityFailure
    (error : Temporal.Worker.LocalActivity.Error) : TaskFailure :=
  let detail := s!"Local Activity batch execution failed: {repr error}"
  match Temporal.Workflow.TaskFailure.handler detail with
  | .ok failure => failure
  | .error conversionError =>
      fallbackFailure s!"{detail}; failure conversion failed: {repr conversionError}"

private partial def drive [Repr FrontendError]
    (executor : Option Temporal.Worker.LocalActivity.BatchExecutor)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (driven : Temporal.Workflow.Engine.Drive Output FrontendError) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError Output) := do
  match driven.view with
  | .complete output => pure (.ok output)
  | .suspended suspension =>
      let some executor := executor
        | let error : Temporal.Workflow.Engine.Error FrontendError :=
            .localActivitiesRequireDriving suspension.requests.size
          return .error (.taskFailure (classify error))
      let executed ← match admission with
        | some admission =>
            executor.executeWithAdmission admission shutdown
              suspension.workflowTime suspension.requests
        | none =>
            executor.execute shutdown suspension.workflowTime
              suspension.requests
      let completions ← match executed with
        | .ok completions => pure completions
        | .error error =>
            return .error (.taskFailure (localActivityFailure error))
      match Temporal.Workflow.Engine.resumeLocalActivities suspension
          completions with
      | .ok next => drive executor admission shutdown next
      | .error error => pure (.error (.taskFailure (classify error)))

private def runWorkflow [Repr FrontendError]
    (config : Config State FrontendError)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (task : Temporal.Workflow.Engine.WorkflowTask) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      (Temporal.Workflow.Engine.Result State)) := do
  match Temporal.Workflow.Engine.runDriven config.temporalNamespace
      config.frontend task with
  | .error error => pure (.error (.taskFailure (classify error)))
  | .ok driven => drive config.localActivities admission shutdown driven

private def startWorkflow [Repr FrontendError]
    (config : Config State FrontendError)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (task : Temporal.Workflow.Engine.WorkflowTask) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      (Temporal.Workflow.Engine.SessionResult State FrontendError)) := do
  match Temporal.Workflow.Engine.startSessionDriven config.temporalNamespace
      config.frontend task with
  | .error error => pure (.error (.taskFailure (classify error)))
  | .ok driven => drive config.localActivities admission shutdown driven

private def withFreshShutdown
    (action : Temporal.Cancellation → IO α) : IO α := do
  let shutdown ← Temporal.Cancellation.create
  action shutdown

private def advanceRetained [Repr FrontendError]
    (config : Config State FrontendError)
    (session : IO.Ref (Temporal.Workflow.Engine.Session State FrontendError))
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (task : Temporal.Workflow.Engine.WorkflowTask) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      Temporal.Worker.Runtime.RetainedWorkflowAttempt) := do
  let current ← session.get
  let result ← match Temporal.Workflow.Engine.advanceSessionDriven
      config.temporalNamespace current task with
    | .error error => pure (.error (.taskFailure (classify error)))
    | .ok driven => drive config.localActivities admission shutdown driven
  match result with
  | .error error => pure (.error error)
  | .ok result => pure (.ok {
      reply := workflowReply result.toResult
      publish := session.set result.session
    })

private def retainedWorkflow [Repr FrontendError]
    (config : Config State FrontendError)
    (session : IO.Ref
      (Temporal.Workflow.Engine.Session State FrontendError)) :
    Temporal.Worker.Runtime.RetainedWorkflow := {
  advance := fun task => withFreshShutdown fun shutdown =>
    advanceRetained config session none shutdown task
  advanceWithContext? := some fun context =>
    advanceRetained config session context.localActivityAdmission
      context.shutdown context.task
  query := fun task => do
    let current ← session.get
    match Temporal.Workflow.Engine.querySession config.temporalNamespace
        current task with
    | .error error => pure (.error (.taskFailure (classify error)))
    | .ok result => pure (.ok (workflowReply result))
}

/-- Build the exact callback installed in `Runtime.Handlers`. -/
def handler [Repr FrontendError]
    (config : Config State FrontendError) : WorkflowTaskHandler := {
  handle := fun task => withFreshShutdown fun shutdown => do
    match ← runWorkflow config none shutdown task with
    | .error error => pure (.error error)
    | .ok result => pure (.ok (workflowReply result))
  handleWithContext? := some fun context => do
    match ← runWorkflow config context.localActivityAdmission
        context.shutdown context.task with
    | .error error => pure (.error error)
    | .ok result => pure (.ok (workflowReply result))
  startRetained? := some fun task => withFreshShutdown fun shutdown => do
    match ← startWorkflow config none shutdown task with
    | .error error => pure (.error error)
    | .ok result => do
        let session ← IO.mkRef result.session
        pure (.ok {
          reply := workflowReply result.toResult
          retained := retainedWorkflow config session
        })
  startRetainedWithContext? := some fun context => do
    match ← startWorkflow config context.localActivityAdmission
        context.shutdown context.task with
    | .error error => pure (.error error)
    | .ok result => do
        let session ← IO.mkRef result.session
        pure (.ok {
          reply := workflowReply result.toResult
          retained := retainedWorkflow config session
        })
}

/-!
## Workflow registry

The replay engine's state and error types vary with each registered Workflow
definition.  `WorkflowTaskHandler` is the intentional type-erasure boundary:
registration constructs a fully typed handler first, then stores that closed
handler beside its exact Temporal Workflow type name.  Dispatch never attempts
to reinterpret one definition as another.
-/

private structure Entry where
  workflowType : String
  handler : WorkflowTaskHandler

/--
A namespace-bound, heterogeneous collection of Workflow definitions.  The
constructor and entry array are private so every resident type name is safe and
unique. Typed frontends are closed over the registry namespace before storage;
the explicitly opaque registration seam retains responsibility for its own
namespace and deterministic execution.
-/
structure Registry where
  private mk ::
  private temporalNamespace : String
  private localActivities : Option Temporal.Worker.LocalActivity.BatchExecutor
  private entries : Array Entry

namespace Registry

/-- Create an empty registry for one safe Temporal namespace. -/
def create?
    (temporalNamespace : String)
    (localActivities : Option Temporal.Worker.LocalActivity.BatchExecutor := none) :
    Option Registry :=
  if Temporal.Identifiers.isSafeNonBlank temporalNamespace then
    some (.mk temporalNamespace localActivities #[])
  else
    none

/-- Create a namespace-bound registry with live Local Activity execution. -/
def createWithLocalActivities?
    (temporalNamespace : String)
    (localActivities : Temporal.Worker.LocalActivity.BatchExecutor) :
    Option Registry :=
  create? temporalNamespace (some localActivities)

/-- Workflow type names in deterministic registration order. -/
def names (registry : Registry) : Array String :=
  registry.entries.map (·.workflowType)

/--
Register an already type-erased handler. This advanced escape hatch preserves
safe, unambiguous type routing but cannot verify the handler's namespace or
determinism; ordinary registrations should use `register?` or
`registerStateful?`, or `registerFrontend?`.
-/
def registerOpaqueHandler?
    (registry : Registry)
    (workflowType : String)
    (workflowHandler : WorkflowTaskHandler) : Option Registry :=
  if !Temporal.Identifiers.isSafeNonBlank workflowType ||
      registry.entries.any (·.workflowType == workflowType) then
    none
  else
    some (.mk registry.temporalNamespace registry.localActivities <|
      registry.entries.push {
      workflowType
      handler := workflowHandler
    })

/--
Register a custom deterministic frontend, closing it over the registry's exact
namespace before crossing the type-erasure boundary.
-/
def registerFrontend? [Repr FrontendError]
    (registry : Registry)
    (workflowType : String)
    (frontend : Temporal.Workflow.Engine.Frontend State FrontendError) :
    Option Registry :=
  registry.registerOpaqueHandler? workflowType <| handler {
    temporalNamespace := registry.temporalNamespace
    frontend
    localActivities := registry.localActivities
  }

/--
Register one codec-backed Workflow definition.  Its distinct input, result,
scheduler-state, and frontend-error types are checked here and erased only
after `WorkflowEngine.handler` has closed over the typed frontend.
-/
def register?
    (registry : Registry)
    (workflowType : String)
    (registered : Temporal.Workflow.Registered Input Result) : Option Registry :=
  registry.registerFrontend? workflowType registered.frontend

/--
Register one codec-backed Workflow with typed deterministic application state.
The state type remains known until the closed frontend crosses the same
handler type-erasure boundary as a stateless registration.
-/
def registerStateful?
    (registry : Registry)
    (workflowType : String)
    (registered : Temporal.Workflow.StatefulRegistered Input Shared Result) :
    Option Registry :=
  registry.registerFrontend? workflowType registered.frontend

private def invalidWorkflowType :
    Temporal.Worker.Runtime.WorkflowHandlerError :=
  Temporal.Worker.Runtime.WorkflowHandlerError.message
    "Temporal workflow task omitted a valid workflow type"

private def unsupportedWorkflowType (workflowType : String) :
    Temporal.Worker.Runtime.WorkflowHandlerError :=
  Temporal.Worker.Runtime.WorkflowHandlerError.message
    s!"unsupported Temporal workflow type '{workflowType}'"

private def entryForTask
    (registry : Registry)
    (task : Temporal.Workflow.Engine.WorkflowTask) :
    Except Temporal.Worker.Runtime.WorkflowHandlerError Entry := do
  let some workflowType := task.workflow_type
    | throw invalidWorkflowType
  unless Temporal.Identifiers.isSafeNonBlank workflowType.name do
    throw invalidWorkflowType
  let some entry := registry.entries.find?
      (·.workflowType == workflowType.name)
    | throw (unsupportedWorkflowType workflowType.name)
  pure entry

/--
Build the exact worker callback for this registry.  Missing, unsafe, and
unknown names fail before any registered handler is invoked.
-/
private def workflowTaskHandler (registry : Registry) : WorkflowTaskHandler := {
  handle := fun task =>
    match entryForTask registry task with
    | .error error => pure (.error error)
    | .ok entry => entry.handler.handle task
  handleWithContext? := some fun context =>
    match entryForTask registry context.task with
    | .error error => pure (.error error)
    | .ok entry =>
        match entry.handler.handleWithContext? with
        | some handle => handle context
        | none => entry.handler.handle context.task
  startRetained? :=
    if registry.entries.all (·.handler.startRetained?.isSome) then
      some fun task =>
        match entryForTask registry task with
        | .error error => pure (.error error)
        | .ok entry =>
            match entry.handler.startRetained? with
            | some start => start task
            | none => pure (.error (.message
                "Temporal Workflow definition cannot retain execution state"))
    else
      none
  startRetainedWithContext? :=
    if registry.entries.all fun entry =>
        entry.handler.startRetainedWithContext?.isSome ||
          entry.handler.startRetained?.isSome then
      some fun context =>
        match entryForTask registry context.task with
        | .error error => pure (.error error)
        | .ok entry =>
            match entry.handler.startRetainedWithContext?,
                entry.handler.startRetained? with
            | some start, _ => start context
            | none, some start => start context.task
            | none, none => pure (.error (.message
                "Temporal Workflow definition cannot retain execution state"))
    else
      none
}

/--
Assemble a Workflow-only runtime after proving that its authoritative
namespace is the one used to close the registered frontends. Empty registries
are rejected before worker startup.
-/
def workflowOnlyHandlersForNamespace?
    (registry : Registry)
    (temporalNamespace : String) :
    Option Temporal.Worker.Runtime.Handlers :=
  if registry.entries.isEmpty ||
      registry.temporalNamespace != temporalNamespace then
    none
  else
    some <| Temporal.Worker.Runtime.Handlers.ofWorkflowHandler
      registry.workflowTaskHandler (some registry.names)

/--
Connection-aware Workflow-only assembly. This is the production constructor:
the same owner supplies the namespace later installed in `Runtime.ofConnection`.
-/
def workflowOnlyHandlersForConnection?
    (registry : Registry)
    (connection : Temporal.Worker.Connection.Owner) :
    Option Temporal.Worker.Runtime.Handlers :=
  registry.workflowOnlyHandlersForNamespace? connection.temporalNamespace

/--
Assemble a combined Workflow/Activity runtime. Workflow admission is enforced
by the registry callback itself. The runtime's shared legacy admission list is
left unset because it also filters Activity tasks by their originating
Workflow type; Activity registration and Workflow registration are independent.
-/
def handlersForNamespace?
    (registry : Registry)
    (temporalNamespace : String)
    (activities : Temporal.Worker.Runtime.Registry) :
    Option Temporal.Worker.Runtime.Handlers :=
  if registry.entries.isEmpty ||
      registry.temporalNamespace != temporalNamespace then
    none
  else
    some <| Temporal.Worker.Runtime.Handlers.ofRegistry
      none registry.workflowTaskHandler activities

/--
Connection-aware combined assembly. Workflow definitions are checked against
the exact owner namespace while Activity routing remains independently owned.
-/
def handlersForConnection?
    (registry : Registry)
    (connection : Temporal.Worker.Connection.Owner)
    (activities : Temporal.Worker.Runtime.Registry) :
    Option Temporal.Worker.Runtime.Handlers :=
  registry.handlersForNamespace?
    connection.temporalNamespace activities

end Registry

end Temporal.Worker.WorkflowEngine
