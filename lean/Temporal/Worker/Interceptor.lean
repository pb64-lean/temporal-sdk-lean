module

public import Temporal.Worker.Runtime
public import Temporal.Worker.LocalActivity

public section

/-!
# Worker execution interceptors

Inbound interceptors decorate the public Worker handler capability, including
the callbacks retained by sticky Workflow sessions. They do not intercept
runtime-owned cache publication, disposal, polling, or settlement mechanics.
-/

namespace Temporal.Worker.Interceptor

open Temporal.Worker.Runtime

inductive Operation where
  | workflowTask
  | workflowSessionStart
  | workflowSessionAdvance
  | workflowQuery
  | activity
  | localActivity
  | nexus
deriving BEq, DecidableEq, Repr

inductive Outcome where
  | succeeded
  | failed
deriving BEq, DecidableEq, Repr

structure Interceptor where
  before : Operation → IO (Except String Unit) := fun _ => pure (.ok ())
  /-- Observational hook; exceptions are isolated from the handler result. -/
  after : Operation → Outcome → IO Unit := fun _ _ => pure ()

private def safeBefore
    (interceptor : Interceptor) (operation : Operation) :
    IO (Except String Unit) :=
  try interceptor.before operation
  catch exception => pure (.error (toString exception))

private def safeAfter
    (interceptor : Interceptor) (operation : Operation) (outcome : Outcome) :
    IO Unit :=
  try interceptor.after operation outcome
  catch _ => pure ()

private partial def invokeFrom
    {Err Result : Type}
    (interceptors : Array Interceptor)
    (index : Nat)
    (operation : Operation)
    (reject : String → Err)
    (classify : Result → Outcome)
    (action : IO (Except Err Result)) : IO (Except Err Result) := do
  let some interceptor := interceptors[index]?
    | action
  match ← safeBefore interceptor operation with
  | .error detail => pure (.error (reject detail))
  | .ok () =>
      let result ← invokeFrom interceptors (index + 1) operation reject classify action
      safeAfter interceptor operation <|
        match result with | .ok reply => classify reply | .error _ => .failed
      pure result

private def invoke
    {Err Result : Type}
    (interceptors : Array Interceptor)
    (operation : Operation)
    (reject : String → Err)
    (action : IO (Except Err Result))
    (classify : Result → Outcome := fun _ => .succeeded) : IO (Except Err Result) :=
  invokeFrom interceptors 0 operation reject classify action

/-- Successful dispatch may still carry a failed or canceled Activity. -/
def activityOutcome : ActivityReply → Outcome
  | .completed _ | .willCompleteAsync => .succeeded
  | .failed _ | .canceled _ => .failed

private def workflowReject (detail : String) : WorkflowHandlerError :=
  .message s!"Worker interceptor rejected Workflow execution: {detail}"

private def activityReject (detail : String) : String :=
  s!"Worker interceptor rejected Activity execution: {detail}"

private def nexusReject (detail : String) : Temporal.Worker.Nexus.Failure := {
  «message» := s!"Worker interceptor rejected Nexus execution: {detail}"
  source := "temporal-sdk-lean"
  failure_info := some (.nexus_handler_failure_info {
    type := "internal"
    retry_behavior :=
      .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
  })
}

private def wrapNexusHandler
    (handler : Temporal.Worker.Nexus.Handler)
    (interceptors : Array Interceptor) : Temporal.Worker.Nexus.Handler := {
  start := fun context =>
    invoke interceptors .nexus nexusReject (handler.start context)
  cancel? := handler.cancel?.map fun cancel context =>
    invoke interceptors .nexus nexusReject (cancel context)
}

private def wrapRetained
    (retained : RetainedWorkflow)
    (interceptors : Array Interceptor) : RetainedWorkflow := {
  advance := fun task =>
    invoke interceptors .workflowSessionAdvance workflowReject
      (retained.advance task)
  query := fun task =>
    invoke interceptors .workflowQuery workflowReject (retained.query task)
  advanceWithContext? := retained.advanceWithContext?.map fun advance context =>
    invoke interceptors .workflowSessionAdvance workflowReject (advance context)
  dispose := retained.dispose
}

private def wrapStart
    (start : RetainedWorkflowStart)
    (interceptors : Array Interceptor) : RetainedWorkflowStart := {
  start with retained := wrapRetained start.retained interceptors
}

private def invokeStart
    (interceptors : Array Interceptor)
    (action : IO (Except WorkflowHandlerError RetainedWorkflowStart)) :
    IO (Except WorkflowHandlerError RetainedWorkflowStart) := do
  match ← invoke interceptors .workflowSessionStart workflowReject action with
  | .ok start => pure (.ok (wrapStart start interceptors))
  | .error error => pure (.error error)

/--
Decorate every user-code execution path in a Worker handler capability.
Retained sessions carry the decorator into later sticky advancements and
direct legacy Queries.
-/
def intercept
    (handlers : Handlers)
    (interceptors : Array Interceptor) : Handlers := {
  pollerMode := handlers.pollerMode
  supportedWorkflowTypes := handlers.supportedWorkflowTypes
  workflow := fun task =>
    invoke interceptors .workflowTask workflowReject (handlers.workflow task)
  startRetained? := handlers.startRetained?.map fun start task =>
    invokeStart interceptors (start task)
  activity := fun context =>
    invoke interceptors .activity activityReject (handlers.activity context) activityOutcome
  activityLivenessEffects := handlers.activityLivenessEffects
  workflowWithContext? := handlers.workflowWithContext?.map fun workflow context =>
    invoke interceptors .workflowTask workflowReject (workflow context)
  startRetainedWithContext? :=
    handlers.startRetainedWithContext?.map fun start context =>
      invokeStart interceptors (start context)
  requiresRetainedWorkflowTasks := handlers.requiresRetainedWorkflowTasks
  nexus := handlers.nexus.map fun registry =>
    registry.mapHandlers (wrapNexusHandler · interceptors)
}

/--
Decorate Local Activity entries with the same ordered Worker interceptor
chain. Apply this before constructing the Local Activity batch executor.
-/
def interceptLocalActivities
    (registry : Temporal.Worker.LocalActivity.Registry)
    (interceptors : Array Interceptor) :
    Temporal.Worker.LocalActivity.Registry :=
  interceptors.foldr (fun interceptor registry =>
    registry.intercept {
      before := fun _ _ => safeBefore interceptor .localActivity
      after := fun _ _ outcome => safeAfter interceptor .localActivity <|
        match outcome with
        | .succeeded => .succeeded
        | .failed => .failed
    }) registry

end Temporal.Worker.Interceptor
