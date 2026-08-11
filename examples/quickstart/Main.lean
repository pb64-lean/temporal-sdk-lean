import Temporal

namespace TemporalQuickstart

private structure GreetingState where
  text : String
  revision : String := ""
  approval : String := ""
  approved : Bool := false

private def greetingWorkflow : Temporal.Workflow.Definition String String := {
  name := "lean.quickstart.GreetingWorkflow"
  inputCodec := Temporal.Payloads.Default.string "greeting name"
  resultCodec := Temporal.Payloads.Default.string "greeting result"
}

private def composeGreeting : Temporal.Activity.Definition String String := {
  name := "lean.quickstart.ComposeGreeting"
  inputCodec := Temporal.Payloads.Default.string "activity name"
  outputCodec := Temporal.Payloads.Default.string "activity greeting"
}

private def approveSignal : Temporal.Workflow.SignalDefinition String := {
  name := "approve"
  inputCodec := Temporal.Payloads.Default.string "approval"
}

private def statusQuery : Temporal.Workflow.QueryDefinition Unit String := {
  name := "status"
  inputCodec := Temporal.Payloads.Default.unit "status query arguments"
  outputCodec := Temporal.Payloads.Default.string "status query result"
}

private def reviseUpdate : Temporal.Workflow.UpdateDefinition String String := {
  name := "revise"
  inputCodec := Temporal.Payloads.Default.string "revision"
  outputCodec := Temporal.Payloads.Default.string "revised greeting"
}

private def oneSecond : _root_.google.protobuf.Duration := {
  seconds := 1
}

private def tenSeconds : _root_.google.protobuf.Duration := {
  seconds := 10
}

private def twoMinutes : _root_.google.protobuf.Duration := {
  seconds := 120
}

private def greetingImplementation :
    Temporal.Workflow.StatefulRegistered String GreetingState String := {
  inputCodec := greetingWorkflow.inputCodec
  resultCodec := greetingWorkflow.resultCodec
  workflow := fun name => {
    state := { text := s!"Preparing a greeting for {name}" }
    workflow := do
      let _ ← Temporal.Workflow.Timer.sleepFor oneSecond
      let greeting ← Temporal.Workflow.Activity.executeTypedOrFail
        composeGreeting name {
        closeTimeouts := .startToClose tenSeconds
      }
      Temporal.Workflow.WorkflowState.modify fun state => {
        state with text := greeting
      }
      Temporal.Workflow.WorkflowState.await (·.approved)
      Temporal.Workflow.Workflow.waitAllHandlersFinished
      let state ← Temporal.Workflow.WorkflowState.get
      return state.text ++ " — " ++ state.revision ++
        " [" ++ state.approval ++ "]"
  }
  query := some <| Temporal.Workflow.StatefulQueryHandler.typed statusQuery
    fun _ state _ => pure state.text
  update := some <| Temporal.Workflow.StatefulUpdateHandler.typed reviseUpdate
    fun _ state revision =>
      let revised := state.text ++ " — " ++ revision
      pure ({ state with revision }, revised)
  asyncSignal := some <|
    Temporal.Workflow.StatefulAsyncSignalHandler.typed approveSignal
    fun _ _ approval => pure do
      Temporal.Workflow.WorkflowState.modify fun state => {
        state with
        approval
        approved := true
      }
}

private def fail [Repr Error] (context : String) (error : Error) : IO α :=
  throw <| IO.userError s!"{context}: {repr error}"

private def expect [Repr Error]
    (context : String) (result : Except Error α) : IO α :=
  match result with
  | .ok value => pure value
  | .error error => fail context error

private def requiredEnvironment (name : String) : IO String := do
  let some value ← IO.getEnv name
    | throw <| IO.userError s!"Set {name} to a Temporal endpoint such as http://localhost:7233"
  if value.isEmpty then
    throw <| IO.userError s!"{name} must not be empty"
  pure value

private def environmentOr (name fallback : String) : IO String := do
  let value ← IO.getEnv name
  pure (value.getD fallback)

private def closeClientConnection
    (connection : Temporal.Client.Connection.Owner) : IO Unit := do
  match ← connection.close with
  | .ok () => pure ()
  | .error error => fail "closing the Client connection" error

private def closeWorkerConnection
    (connection : Temporal.Worker.Connection.Owner) : IO Unit := do
  match ← connection.close with
  | .ok () => pure ()
  | .error error => fail "closing the Worker connection" error

private def terminateAfterClientFailure
    (handle : Temporal.WorkflowHandle.Handle String) : IO Unit := do
  try
    match ← handle.terminate "quickstart stopped after a client-side error" with
    | .ok () => pure ()
    | .error error =>
        IO.eprintln s!"warning: quickstart Workflow cleanup failed: {repr error}"
  catch error =>
    IO.eprintln s!"warning: quickstart Workflow cleanup raised: {error}"

private def runExample
    (address temporalNamespace taskQueue workflowId : String) : IO Unit := do
  let workerConnection ← expect "connecting the Worker" <|
    ← Temporal.Worker.Connection.create (pure (.ok {
      address
      temporalNamespace
      taskQueue
    }))
  try
    let activities ← match
        Temporal.Worker.Runtime.Registry.empty.registerDefinition? composeGreeting
          (fun name _ _ => pure (.ok s!"Hello, {name}!")) with
      | some registry => pure registry
      | none => throw <| IO.userError "Activity registration was rejected"
    let workflows ← match
        Temporal.Worker.WorkflowEngine.Registry.create? temporalNamespace with
      | some registry => pure registry
      | none => throw <| IO.userError "Workflow registry namespace was rejected"
    let workflows ← match workflows.registerStatefulDefinition?
        greetingWorkflow greetingImplementation with
      | some registry => pure registry
      | none => throw <| IO.userError "Workflow registration was rejected"
    let handlers ← match workflows.handlersForConnection?
        workerConnection activities with
      | some handlers => pure handlers
      | none => throw <| IO.userError "Worker handler assembly was rejected"
    let workerOptions : Temporal.Worker.WorkerOptions := {
      maxConcurrentWorkflowTasks := 2
      maxConcurrentActivities := 2
    }
    let runtime := Temporal.Worker.Runtime.Runtime.ofConnectionWithOptions
      workerConnection handlers workerOptions
    let worker ← expect "starting the Worker" (← runtime.start)
    try
      expect "waiting for Worker pollers" (← worker.awaitPollingStarted)
      let clientIdentity := "temporal-lean-quickstart-" ++
        (← Temporal.Identifiers.randomUuidV4)
      let clientConnection ← expect "connecting the Client" <|
        ← Temporal.Client.Connection.create (pure (.ok {
          address
          temporalNamespace
          defaultTaskQueue := taskQueue
          identity := clientIdentity
        }))
      try
        let client := clientConnection.client
        let started ← expect "starting the Workflow" <|
          ← client.startWorkflow greetingWorkflow "Temporal" {
            workflowId
            workflowExecutionTimeout := some twoMinutes
            workflowRunTimeout := some twoMinutes
          }
        let handle ← match started with
          | .confirmed handle => pure handle
          | .uncertain evidence =>
              match ← evidence.replay with
              | .ok (.confirmed handle) => pure handle
              | .ok .notRecoverableNow =>
                  throw <| IO.userError <|
                    s!"Workflow Start reconciliation found no recoverable execution for " ++
                      s!"request ID '{evidence.requestId}'"
              | .error error =>
                  throw <| IO.userError <|
                    s!"Workflow Start remains ambiguous for Workflow ID " ++
                      s!"'{evidence.workflowId}' and request ID " ++
                      s!"'{evidence.requestId}': {repr error}"
        IO.println s!"started workflow {workflowId} (run {handle.identity.runId})"

        let cancellation ← Temporal.Cancellation.create
        let outcome ← try
          let initialStatus ← expect "querying Workflow status" <|
            ← handle.queryTyped cancellation statusQuery ()
          IO.println s!"query: {initialStatus}"

          let updateId ← Temporal.Identifiers.randomUuidV4
          let updateRequestId ← Temporal.Identifiers.randomUuidV4
          let updateOutcome ← expect "executing Workflow Update" <|
            ← handle.executeUpdate cancellation reviseUpdate
              "reviewed by the Client" {
                updateId
                requestId := updateRequestId
              }
          match updateOutcome with
          | .succeeded revised => IO.println s!"update: {revised}"
          | .failed failure =>
              throw <| IO.userError
                s!"Workflow Update failed: {failure.«message»}"

          let signalRequestId ← Temporal.Identifiers.randomUuidV4
          expect "signaling the Workflow" <|
            ← handle.signalTyped approveSignal signalRequestId "approved"
          IO.println "signal: approved"

          expect "waiting for the typed Workflow result" <|
            ← handle.result cancellation
        catch error =>
          terminateAfterClientFailure handle
          throw error
        match outcome with
        | .completed result => IO.println s!"result: {result}"
        | .failed failure =>
            throw <| IO.userError s!"Workflow failed: {failure.«message»}"
        | .timedOut => throw <| IO.userError "Workflow timed out"
        | .canceled => throw <| IO.userError "Workflow was canceled"
        | .terminated reason =>
            throw <| IO.userError s!"Workflow was terminated: {reason}"
        | .continuedAsNew _ =>
            throw <| IO.userError "Workflow unexpectedly continued as new"
      finally
        closeClientConnection clientConnection
    finally
      expect "stopping the Worker" (← worker.close)
  finally
    closeWorkerConnection workerConnection

def main : IO Unit := do
  let address ← requiredEnvironment "TEMPORAL_ADDRESS"
  let temporalNamespace ← environmentOr "TEMPORAL_NAMESPACE" "default"
  let taskQueue ← environmentOr "TEMPORAL_TASK_QUEUE" "lean-quickstart"
  let workflowId ← match ← IO.getEnv "TEMPORAL_WORKFLOW_ID" with
    | some workflowId => pure workflowId
    | none => pure <| "lean-quickstart-" ++
        (← Temporal.Identifiers.randomUuidV4)
  runExample address temporalNamespace taskQueue workflowId

end TemporalQuickstart

def main : IO Unit :=
  TemporalQuickstart.main
