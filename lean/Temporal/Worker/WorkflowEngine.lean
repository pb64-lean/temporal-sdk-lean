module

public import Temporal.Identifiers
public import Temporal.Worker.LocalActivity
public import Temporal.Worker.Runtime
public import Temporal.Workflow.API
public import Temporal.Workflow.Definition
public import Temporal.Workflow.TaskFailure

public section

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
  /-- Per-type Worker Deployment routing behavior. -/
  versioningBehavior : Temporal.Workflow.VersioningBehavior :=
    .VERSIONING_BEHAVIOR_UNSPECIFIED
  /-- Extract non-durable warnings from the final deterministic state. -/
  warnings : State → Array String := fun _ => #[]
  /-- Fallback build ID for raw handler entry points without runtime context. -/
  liveBuildId : String := ""

private def maximumWorkflowTaskTimeoutSeconds : Int64 :=
  315_576_000_000

private def workflowTaskTimeoutMilliseconds
    (task : Temporal.Workflow.Engine.WorkflowTask) : Except String Nat := do
  let some started := task.history.bind fun history =>
      history.events.find? fun event =>
        event.event_type == Temporal.Proto.eventWorkflowExecutionStarted
    | throw "Workflow History omitted WorkflowExecutionStarted"
  let some (.workflow_execution_started_event_attributes attributes) :=
      started.attributes
    | throw "WorkflowExecutionStarted omitted its attributes"
  let some timeout := attributes.workflow_task_timeout
    | throw "WorkflowExecutionStarted omitted workflow_task_timeout"
  if timeout.seconds < 0 || timeout.seconds > maximumWorkflowTaskTimeoutSeconds ||
      timeout.nanos < 0 || timeout.nanos >= 1_000_000_000 then
    throw "workflow_task_timeout was not a canonical positive duration"
  let milliseconds := timeout.seconds.toInt.toNat * 1000 +
    (timeout.nanos.toInt.toNat + 999_999) / 1_000_000
  if milliseconds == 0 then
    throw "workflow_task_timeout must be positive"
  pure milliseconds

private def heartbeatDelayMilliseconds (workflowTaskTimeout : Nat) : Nat :=
  max 1 ((workflowTaskTimeout * 4) / 5)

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
    (config : Config State FrontendError)
    (result : Temporal.Workflow.Engine.Result State) : WorkflowReply := {
  commands := result.completion.commands
  messages := result.completion.messages
  coreUsedFlags := result.completion.coreUsedFlags
  sdkMetadata := some result.completion.sdkMetadata
  queryResults := result.completion.queryResults
  legacyQueryResult := result.completion.legacyQueryResult
  forceCreateNewWorkflowTask :=
    result.completion.forceCreateNewWorkflowTask
  versioningBehavior := config.versioningBehavior
  warnings := config.warnings result.finalState
  logs := result.completion.logs
}

private def localActivityFailure
    (error : Temporal.Worker.LocalActivity.Error) : TaskFailure :=
  let detail := s!"Local Activity batch execution failed: {repr error}"
  match Temporal.Workflow.TaskFailure.handler detail with
  | .ok failure => failure
  | .error conversionError =>
      fallbackFailure s!"{detail}; failure conversion failed: {repr conversionError}"

private def malformedWorkflowTaskFailure (detail : String) : TaskFailure :=
  match Temporal.Workflow.TaskFailure.malformedHistory detail with
  | .ok failure => failure
  | .error conversionError =>
      fallbackFailure
        s!"{detail}; failure conversion failed: {repr conversionError}"

private structure RetainedLocalActivityOwner where
  executor : Option Temporal.Worker.LocalActivity.BatchExecutor
  admission : Option Temporal.Worker.LocalActivityAdmission.Admission
  shutdown : Grpc.Cancellation
  stream : IO.Ref (Option Temporal.Worker.LocalActivity.StreamingOwner)

namespace RetainedLocalActivityOwner

private def create
    (executor : Option Temporal.Worker.LocalActivity.BatchExecutor)
    (admission : Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Grpc.Cancellation) : IO RetainedLocalActivityOwner := do
  pure { executor, admission, shutdown, stream := ← IO.mkRef none }

private def getOrOpen
    (owner : RetainedLocalActivityOwner) :
    IO (Except Temporal.Worker.LocalActivity.Error
      (Option Temporal.Worker.LocalActivity.StreamingOwner)) := do
  if let some stream ← owner.stream.get then
    return .ok (some stream)
  let some executor := owner.executor | return .ok none
  let opened ← match owner.admission with
    | some admission =>
        executor.openStreamWithAdmission admission owner.shutdown
    | none => executor.openStream owner.shutdown
  match opened with
  | .error error => pure (.error error)
  | .ok stream =>
      owner.stream.set (some stream)
      pure (.ok (some stream))

private def dispose (owner : RetainedLocalActivityOwner) : IO Unit := do
  let some stream ← owner.stream.get | return ()
  discard <| stream.cancelAndJoin

end RetainedLocalActivityOwner

private def closeAfterLocalActivityFailure
    (owner : RetainedLocalActivityOwner)
    (error : Temporal.Worker.LocalActivity.Error) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError α) := do
  owner.dispose
  pure (.error (.taskFailure (localActivityFailure error)))

private def closeAfterEngineFailure [Repr FrontendError]
    (owner : RetainedLocalActivityOwner)
    (error : Temporal.Workflow.Engine.Error FrontendError) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError α) := do
  owner.dispose
  pure (.error (.taskFailure (classify error)))

private def retainedHeartbeatDeadline
    (owner : RetainedLocalActivityOwner)
    (stream : Temporal.Worker.LocalActivity.StreamingOwner)
    (workflowTaskTimeout : Except String Nat)
    (ingestionTimeMilliseconds : Nat)
    (deadlineMilliseconds : Option Nat) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError Nat) := do
  match deadlineMilliseconds with
  | some deadline => pure (.ok deadline)
  | none =>
      let timeout ← match workflowTaskTimeout with
        | .ok timeout => pure timeout
        | .error detail =>
            owner.dispose
            return .error (.taskFailure
              (malformedWorkflowTaskFailure detail))
      let startedAt ←
        if ingestionTimeMilliseconds != 0 then
          pure ingestionTimeMilliseconds
        else
          match ← stream.nowMilliseconds with
          | .ok current => pure current
          | .error error =>
              return ← closeAfterLocalActivityFailure owner error
      pure (.ok (startedAt + heartbeatDelayMilliseconds timeout))

private def forceRetainedWorkflowTask
    (result : Temporal.Workflow.Engine.SessionResult State FrontendError) :
    Temporal.Workflow.Engine.SessionResult State FrontendError := {
  result with
  completion := {
    result.completion with forceCreateNewWorkflowTask := true
  }
}

private def settleRetainedTracking [Repr FrontendError]
    (owner : RetainedLocalActivityOwner)
    (workflowTaskTimeout : Except String Nat)
    (ingestionTimeMilliseconds : Nat)
    (deadlineMilliseconds : Option Nat)
    (result : Temporal.Workflow.Engine.SessionResult State FrontendError) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      (Temporal.Workflow.Engine.SessionResult State FrontendError)) := do
  -- An accepted terminal reply causes Runtime to drop and dispose the retained
  -- owner. Signal every accepted Local Activity now, matching Core's
  -- terminating-run cancellation, but leave exact joining to disposal.
  if Temporal.Workflow.Machine.Store.isTerminating result.finalStore then
    if let some stream ← owner.stream.get then
      stream.requestCancellationOfAll
    return .ok result
  let some stream ← owner.stream.get | return .ok result
  let snapshot ← stream.snapshot
  if let some error := snapshot.firstError then
    return ← closeAfterLocalActivityFailure owner error
  if snapshot.closing || snapshot.closed then
    return ← closeAfterLocalActivityFailure owner .shutdown
  if snapshot.heartbeatSequences.isEmpty then
    return .ok result
  let deadline ← match ← retainedHeartbeatDeadline owner stream
      workflowTaskTimeout ingestionTimeMilliseconds deadlineMilliseconds with
    | .ok deadline => pure deadline
    | .error error => return .error error
  match ← stream.waitForTrackingUntil deadline with
  | .error error => closeAfterLocalActivityFailure owner error
  | .ok .closed => closeAfterLocalActivityFailure owner .shutdown
  | .ok .settled => pure (.ok result)
  | .ok .deadline => pure (.ok (forceRetainedWorkflowTask result))

private partial def driveRetained [Repr FrontendError]
    (owner : RetainedLocalActivityOwner)
    (workflowTaskTimeout : Except String Nat)
    (ingestionTimeMilliseconds : Nat)
    (driven : Temporal.Workflow.Engine.Drive
      (Temporal.Workflow.Engine.SessionResult State FrontendError)
      FrontendError)
    (deadlineMilliseconds : Option Nat := none) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      (Temporal.Workflow.Engine.SessionResult State FrontendError)) := do
  match driven.view with
  | .complete output =>
      settleRetainedTracking owner workflowTaskTimeout
        ingestionTimeMilliseconds deadlineMilliseconds output
  | .suspended suspension =>
      let stream ← match ← owner.getOrOpen with
        | .ok (some stream) => pure stream
        | .ok none =>
            let error : Temporal.Workflow.Engine.Error FrontendError :=
              .localActivitiesRequireDriving suspension.work.size
            return ← closeAfterEngineFailure owner error
        | .error error =>
            return ← closeAfterLocalActivityFailure owner error
      match ← stream.submit suspension.workflowTime suspension.work with
      | .error error =>
          return ← closeAfterLocalActivityFailure owner error
      | .ok () => pure ()
      let deadlineMilliseconds ← match ← retainedHeartbeatDeadline owner
          stream workflowTaskTimeout ingestionTimeMilliseconds
            deadlineMilliseconds with
        | .ok deadline => pure deadline
        | .error error => return .error error
      if suspension.heartbeatCheckpoint.isNone then
        -- Pre-dispatch cancellation reserves its exact marker position, so no
        -- checkpoint is safe until the stream's synchronous synthetic
        -- completion fills that reservation. Consume only this already-ready
        -- no-checkpoint result ahead of an expired heartbeat deadline.
        match ← stream.poll with
        | .error error =>
            return ← closeAfterLocalActivityFailure owner error
        | .ok .closed =>
            return ← closeAfterLocalActivityFailure owner .shutdown
        | .ok .pending => pure ()
        | .ok (.completion completion) =>
            match Temporal.Workflow.Engine.resumeLocalActivities suspension
                #[completion] with
            | .error error =>
                return ← closeAfterEngineFailure owner error
            | .ok next =>
                return ← driveRetained owner workflowTaskTimeout
                  ingestionTimeMilliseconds next (some deadlineMilliseconds)
      match ← stream.waitUntil deadlineMilliseconds with
      | .error error =>
          closeAfterLocalActivityFailure owner error
      | .ok .closed =>
          closeAfterLocalActivityFailure owner .shutdown
      | .ok .deadline =>
          match suspension.heartbeatCheckpoint with
          | some checkpoint => pure (.ok checkpoint)
          | none =>
              let error : Temporal.Workflow.Engine.Error FrontendError :=
                .localActivitiesRequireDriving suspension.work.size
              closeAfterEngineFailure owner error
      | .ok (.completion completion) =>
          match Temporal.Workflow.Engine.resumeLocalActivities suspension
              #[completion] with
          | .error error => closeAfterEngineFailure owner error
          | .ok next =>
              driveRetained owner workflowTaskTimeout
                ingestionTimeMilliseconds next (some deadlineMilliseconds)

private partial def drive [Repr FrontendError]
    (executor : Option Temporal.Worker.LocalActivity.BatchExecutor)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Grpc.Cancellation)
    (driven : Temporal.Workflow.Engine.Drive Output FrontendError) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError Output) := do
  match driven.view with
  | .complete output => pure (.ok output)
  | .suspended suspension =>
      let some executor := executor
        | let error : Temporal.Workflow.Engine.Error FrontendError :=
            .localActivitiesRequireDriving suspension.work.size
          return .error (.taskFailure (classify error))
      let executed ← match admission with
        | some admission =>
            executor.executeWithAdmissionWork admission shutdown
              suspension.workflowTime suspension.work
        | none =>
            executor.executeWork shutdown suspension.workflowTime
              suspension.work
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
    (shutdown : Grpc.Cancellation)
    (task : Temporal.Workflow.Engine.WorkflowTask)
    (liveBuildId : String := config.liveBuildId) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      (Temporal.Workflow.Engine.Result State)) := do
  match Temporal.Workflow.Engine.runDriven config.temporalNamespace
      config.frontend task liveBuildId with
  | .error error => pure (.error (.taskFailure (classify error)))
  | .ok driven => drive config.localActivities admission shutdown driven

private def startWorkflow [Repr FrontendError]
    (config : Config State FrontendError)
    (owner : RetainedLocalActivityOwner)
    (workflowTaskTimeout : Except String Nat)
    (ingestionTimeMilliseconds : Nat)
    (task : Temporal.Workflow.Engine.WorkflowTask)
    (liveBuildId : String := config.liveBuildId) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      (Temporal.Workflow.Engine.SessionResult State FrontendError)) := do
  match Temporal.Workflow.Engine.startSessionDriven config.temporalNamespace
      config.frontend task liveBuildId with
  | .error error => closeAfterEngineFailure owner error
  | .ok driven =>
      driveRetained owner workflowTaskTimeout ingestionTimeMilliseconds driven

private def withFreshShutdown
    (action : Grpc.Cancellation → IO α) : IO α := do
  let shutdown ← Grpc.Cancellation.create
  action shutdown

private def advanceRetained [Repr FrontendError]
    (config : Config State FrontendError)
    (session : IO.Ref (Temporal.Workflow.Engine.Session State FrontendError))
    (owner : RetainedLocalActivityOwner)
    (workflowTaskTimeout : Except String Nat)
    (ingestionTimeMilliseconds : Nat)
    (task : Temporal.Workflow.Engine.WorkflowTask)
    (liveBuildId : String := config.liveBuildId) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      Temporal.Worker.Runtime.RetainedWorkflowAttempt) := do
  let current ← session.get
  let result ← match Temporal.Workflow.Engine.advanceSessionDriven
      config.temporalNamespace current task liveBuildId with
    | .error error => closeAfterEngineFailure owner error
    | .ok driven =>
        driveRetained owner workflowTaskTimeout ingestionTimeMilliseconds driven
  match result with
  | .error error => pure (.error error)
  | .ok result => pure (.ok {
      reply := workflowReply config result.toResult
      publish := session.set result.session
    })

private def retainedWorkflow [Repr FrontendError]
    (config : Config State FrontendError)
    (session : IO.Ref
      (Temporal.Workflow.Engine.Session State FrontendError))
    (owner : RetainedLocalActivityOwner)
    (workflowTaskTimeout : Except String Nat) :
    Temporal.Worker.Runtime.RetainedWorkflow := {
  advance := fun task =>
    advanceRetained config session owner workflowTaskTimeout 0 task
  advanceWithContext? := some fun context =>
    advanceRetained config session owner workflowTaskTimeout
      context.ingestionTimeMilliseconds context.task context.workerBuildId
  query := fun task => do
    let current ← session.get
    match Temporal.Workflow.Engine.querySession config.temporalNamespace
        current task with
    | .error error => pure (.error (.taskFailure (classify error)))
    | .ok result => pure (.ok (workflowReply config result))
  dispose := owner.dispose
}

private def startRetainedWorkflow [Repr FrontendError]
    (config : Config State FrontendError)
    (admission : Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Grpc.Cancellation)
    (ingestionTimeMilliseconds : Nat)
    (task : Temporal.Workflow.Engine.WorkflowTask)
    (liveBuildId : String := config.liveBuildId) :
    IO (Except Temporal.Worker.Runtime.WorkflowHandlerError
      Temporal.Worker.Runtime.RetainedWorkflowStart) := do
  let owner ← RetainedLocalActivityOwner.create config.localActivities
    admission shutdown
  let workflowTaskTimeout := workflowTaskTimeoutMilliseconds task
  match ← startWorkflow config owner workflowTaskTimeout
      ingestionTimeMilliseconds task liveBuildId with
  | .error error => pure (.error error)
  | .ok result => do
      let session ← IO.mkRef result.session
      pure (.ok {
        reply := workflowReply config result.toResult
        retained := retainedWorkflow config session owner workflowTaskTimeout
      })

/-- Build the exact callback installed in `Runtime.Handlers`. -/
def handler [Repr FrontendError]
    (config : Config State FrontendError) : WorkflowTaskHandler := {
  handle := fun task => withFreshShutdown fun shutdown => do
    match ← runWorkflow config none shutdown task with
    | .error error => pure (.error error)
    | .ok result => pure (.ok (workflowReply config result))
  handleWithContext? := some fun context => do
    match ← runWorkflow config context.localActivityAdmission
        context.shutdown context.task context.workerBuildId with
    | .error error => pure (.error error)
    | .ok result => pure (.ok (workflowReply config result))
  startRetained? := some fun task => withFreshShutdown fun shutdown => do
    startRetainedWorkflow config none shutdown 0 task
  startRetainedWithContext? := some fun context =>
    startRetainedWorkflow config context.localActivityAdmission
      context.shutdown context.ingestionTimeMilliseconds context.task
      context.workerBuildId
  requiresRetainedWorkflowTasks := config.localActivities.isSome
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
    (frontend : Temporal.Workflow.Engine.Frontend State FrontendError)
    (versioningBehavior : Temporal.Workflow.VersioningBehavior :=
      .VERSIONING_BEHAVIOR_UNSPECIFIED)
    (warnings : State → Array String := fun _ => #[]) :
    Option Registry :=
  if !versioningBehavior.isKnown then
    none
  else
    registry.registerOpaqueHandler? workflowType <| handler {
      temporalNamespace := registry.temporalNamespace
      frontend
      localActivities := registry.localActivities
      versioningBehavior
      warnings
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
    registered.versioningBehavior (fun state => state.warnings)

/--
Register a Workflow implementation under its shared definition. The definition
is authoritative for the type name and both codecs; codec fields retained by
the lower-level `Registered` compatibility form are deliberately replaced.
-/
def registerDefinition?
    (registry : Registry)
    (definition : Temporal.Workflow.Definition Input Result)
    (registered : Temporal.Workflow.Registered Input Result) : Option Registry :=
  let registered := {
    registered with
    inputCodec := definition.inputCodec
    resultCodec := definition.resultCodec
    payloadCodecs := definition.payloadCodecs
  }
  registry.registerFrontend? definition.name registered.frontend
    registered.versioningBehavior (fun state => state.warnings)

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
    registered.versioningBehavior (fun state => state.warnings)

/--
Register a typed-state Workflow implementation under its shared definition.
The definition supplies the exact type name and codecs before the frontend is
closed over its application state.
-/
def registerStatefulDefinition?
    (registry : Registry)
    (definition : Temporal.Workflow.Definition Input Result)
    (registered : Temporal.Workflow.StatefulRegistered Input Shared Result) :
    Option Registry :=
  let registered := {
    registered with
    inputCodec := definition.inputCodec
    resultCodec := definition.resultCodec
    payloadCodecs := definition.payloadCodecs
  }
  registry.registerFrontend? definition.name registered.frontend
    registered.versioningBehavior (fun state => state.warnings)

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
  requiresRetainedWorkflowTasks :=
    registry.localActivities.isSome ||
      registry.entries.any (·.handler.requiresRetainedWorkflowTasks)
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
