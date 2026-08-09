import Temporal.Worker.Runtime
import Temporal.Workflow.Engine
import Temporal.Workflow.TaskFailure

/-!
# Live non-sticky Workflow Engine adapter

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

private def unsupportedLegacyResult : TaskFailure :=
  match Temporal.Workflow.TaskFailure.unsupportedFeature
      "Legacy Workflow Query completion requires its separate response RPC" with
  | .ok failure => failure
  | .error error =>
      fallbackFailure s!"Legacy Query failure conversion failed: {repr error}"

/-- Build the exact callback installed in `Runtime.Handlers`. -/
def handler [Repr FrontendError]
    (config : Config State FrontendError) : WorkflowTaskHandler :=
  Temporal.Worker.Runtime.WorkflowTaskHandler.ofTaskFailureCallback fun task =>
    match Temporal.Workflow.Engine.run config.temporalNamespace
        config.frontend task with
    | .error error => pure (.error (classify error))
    | .ok result =>
        if result.completion.legacyQueryResult.isSome then
          pure (.error unsupportedLegacyResult)
        else
          pure (.ok {
            commands := result.completion.commands
            queryResults := result.completion.queryResults
            forceCreateNewWorkflowTask :=
              result.completion.forceCreateNewWorkflowTask
          })

end Temporal.Worker.WorkflowEngine
