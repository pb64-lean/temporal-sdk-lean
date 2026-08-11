import Temporal.Worker.Interceptor

namespace Temporal.Test.WorkerInterceptor

open Temporal.Worker.Interceptor
open Temporal.Worker.Runtime

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def append (events : IO.Ref (Array String)) (event : String) : IO Unit :=
  events.modify (·.push event)

private def recording
    (name : String) (events : IO.Ref (Array String)) : Interceptor := {
  before := fun operation => do
    append events s!"{name}:before:{repr operation}"
    pure (.ok ())
  after := fun operation outcome =>
    append events s!"{name}:after:{repr operation}:{repr outcome}"
}

private def baseHandlers
    (workflowCalls activityCalls : IO.Ref Nat) : Handlers :=
  let retainedStart := fun () => do
    workflowCalls.modify (· + 1)
    pure (.ok {
      reply := { commands := #[] }
      retained := {
        advance := fun _ => do
          workflowCalls.modify (· + 1)
          pure (.ok { reply := { commands := #[] } })
        query := fun _ => do
          workflowCalls.modify (· + 1)
          pure (.ok { commands := #[] })
        advanceWithContext? := some fun _ => do
          workflowCalls.modify (· + 1)
          pure (.ok { reply := { commands := #[] } })
      }
    })
  {
  workflow := fun _ => do
    workflowCalls.modify (· + 1)
    pure (.ok { commands := #[] })
  startRetained? := some fun _ => retainedStart ()
  startRetainedWithContext? := some fun _ => retainedStart ()
  activity := fun _ => do
    activityCalls.modify (· + 1)
    pure (.ok (.completed none))
}

private def testWorkflowOrdering : IO Unit := do
  let events ← IO.mkRef #[]
  let workflowCalls ← IO.mkRef 0
  let activityCalls ← IO.mkRef 0
  let handlers := intercept (baseHandlers workflowCalls activityCalls) #[
    recording "outer" events,
    recording "inner" events,
  ]
  let result ← handlers.workflow {}
  expect result.isOk "intercepted Workflow handler lost success"
  expect ((← workflowCalls.get) == 1)
    "intercepted Workflow handler changed invocation cardinality"
  expect ((← events.get) == #[
      "outer:before:Temporal.Worker.Interceptor.Operation.workflowTask",
      "inner:before:Temporal.Worker.Interceptor.Operation.workflowTask",
      "inner:after:Temporal.Worker.Interceptor.Operation.workflowTask:Temporal.Worker.Interceptor.Outcome.succeeded",
      "outer:after:Temporal.Worker.Interceptor.Operation.workflowTask:Temporal.Worker.Interceptor.Outcome.succeeded",
    ]) "Worker interceptors did not nest in declaration order"

private def testRetainedSessionCoverage : IO Unit := do
  let events ← IO.mkRef #[]
  let workflowCalls ← IO.mkRef 0
  let activityCalls ← IO.mkRef 0
  let handlers := intercept (baseHandlers workflowCalls activityCalls) #[
    recording "trace" events,
  ]
  let some start := handlers.startRetained?
    | fail "interception removed retained-session support"
  let started ← match ← start {} with
    | .ok started => pure started
    | .error _ => fail "retained start failed"
  let advanced ← started.retained.advance {}
  expect advanced.isOk "retained advancement failed through interceptor"
  let queried ← started.retained.query {}
  expect queried.isOk "retained Query failed through interceptor"
  expect ((← workflowCalls.get) == 3)
    "retained callbacks did not reach their exact underlying handlers"
  expect ((← events.get).map (fun event =>
      if event.contains "before" then event else "after") == #[
        "trace:before:Temporal.Worker.Interceptor.Operation.workflowSessionStart",
        "after",
        "trace:before:Temporal.Worker.Interceptor.Operation.workflowSessionAdvance",
        "after",
        "trace:before:Temporal.Worker.Interceptor.Operation.workflowQuery",
        "after",
      ]) "sticky start, advance, and Query were not all intercepted"

private def testActivityRejection : IO Unit := do
  let workflowCalls ← IO.mkRef 0
  let activityCalls ← IO.mkRef 0
  let rejectActivity : Interceptor := {
    before := fun operation =>
      if operation == .activity then pure (.error "draining")
      else pure (.ok ())
  }
  let handlers := intercept (baseHandlers workflowCalls activityCalls)
    #[rejectActivity]
  let shutdown ← Temporal.Cancellation.create
  let cancellation ← Temporal.Cancellation.create
  let context : ActivityContext := {
    task := {}
    shutdown
    cancellation
    cancellationInfo := pure none
    heartbeat := fun _ => pure (.ok ())
  }
  match ← handlers.activity context with
  | .error "Worker interceptor rejected Activity execution: draining" => pure ()
  | _ => fail "Activity rejection lost its classified handler error"
  expect ((← activityCalls.get) == 0)
    "rejected Activity reached application code"

private def testContextAwareRetainedCoverage : IO Unit := do
  let events ← IO.mkRef #[]
  let workflowCalls ← IO.mkRef 0
  let activityCalls ← IO.mkRef 0
  let handlers := intercept (baseHandlers workflowCalls activityCalls) #[
    recording "trace" events,
  ]
  let shutdown ← Temporal.Cancellation.create
  let context : WorkflowTaskContext := { task := {}, shutdown }
  let some start := handlers.startRetainedWithContext?
    | fail "interception removed shutdown-aware retained start"
  let started ← match ← start context with
    | .ok started => pure started
    | .error _ => fail "shutdown-aware retained start failed"
  let some advance := started.retained.advanceWithContext?
    | fail "interception removed shutdown-aware retained advancement"
  expect (← advance context).isOk
    "shutdown-aware retained advancement failed through interceptor"
  expect ((← workflowCalls.get) == 2)
    "shutdown-aware retained callbacks changed invocation cardinality"
  expect ((← events.get).size == 4)
    "shutdown-aware retained start and advancement were not both intercepted"

private def testAfterFailureIsolation : IO Unit := do
  let workflowCalls ← IO.mkRef 0
  let activityCalls ← IO.mkRef 0
  let broken : Interceptor := {
    after := fun _ _ => throw (IO.userError "metrics sink unavailable")
  }
  let handlers := intercept (baseHandlers workflowCalls activityCalls) #[broken]
  expect (← handlers.workflow {}).isOk
    "after-hook exception replaced a successful Workflow result"

private def localStringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
  decode := fun payloads => Temporal.Payloads.stringAt payloads.payloads 0 "input"
}

private def testLocalActivityCoverage : IO Unit := do
  let events ← IO.mkRef #[]
  let bodyCalls ← IO.mkRef 0
  let registry ← match Temporal.Worker.LocalActivity.Registry.empty.register
      "local-echo" localStringCodec localStringCodec
      (fun input _ _ => do bodyCalls.modify (· + 1); pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let intercepted := interceptLocalActivities registry #[
    recording "outer" events,
    recording "inner" events,
  ]
  let shutdown ← Temporal.Cancellation.create
  let request : Temporal.Worker.LocalActivity.Request := {
    seq := 1
    activity_id := "intercepted-local"
    activity_type := "local-echo"
    arguments := (localStringCodec.encode "hello").payloads
    start_to_close_timeout := some { seconds := 60 }
  }
  expect (← Temporal.Worker.LocalActivity.execute intercepted shutdown request).isOk
    "intercepted Local Activity lost success"
  expect ((← bodyCalls.get) == 1)
    "intercepted Local Activity changed invocation cardinality"
  expect ((← events.get) == #[
      "outer:before:Temporal.Worker.Interceptor.Operation.localActivity",
      "inner:before:Temporal.Worker.Interceptor.Operation.localActivity",
      "inner:after:Temporal.Worker.Interceptor.Operation.localActivity:Temporal.Worker.Interceptor.Outcome.succeeded",
      "outer:after:Temporal.Worker.Interceptor.Operation.localActivity:Temporal.Worker.Interceptor.Outcome.succeeded",
    ]) "Local Activity interceptors did not nest in declaration order"

  let rejected := interceptLocalActivities registry #[{
    before := fun operation =>
      if operation == .localActivity then pure (.error "draining")
      else pure (.ok ())
  }]
  expect (← Temporal.Worker.LocalActivity.execute rejected shutdown request).isOk
    "Local Activity interceptor rejection escaped the executor boundary"
  expect ((← bodyCalls.get) == 1)
    "rejected Local Activity reached application code"

private def testNexusCoverage : IO Unit := do
  let events ← IO.mkRef #[]
  let workflowCalls ← IO.mkRef 0
  let activityCalls ← IO.mkRef 0
  let nexusCalls ← IO.mkRef 0
  let some registry := Temporal.Worker.Nexus.Registry.empty.register?
      "payments" "charge" {
        start := fun _ => do
          nexusCalls.modify (· + 1)
          pure (.ok { variant := some (.async_success {
            operation_token := "operation-1"
          }) })
      }
    | fail "Nexus interceptor registration failed"
  let handlers := intercept {
      baseHandlers workflowCalls activityCalls with nexus := some registry
    } #[recording "outer" events, recording "inner" events]
  let some intercepted := handlers.nexus
    | fail "Worker interception removed Nexus polling capability"
  let result ← Temporal.Worker.Nexus.dispatch intercepted {
    variant := some (.start_operation {
      service := "payments"
      operation := "charge"
    })
  }
  expect result.isOk "intercepted Nexus handler lost success"
  expect ((← nexusCalls.get) == 1)
    "intercepted Nexus handler changed invocation cardinality"
  expect ((← events.get) == #[
      "outer:before:Temporal.Worker.Interceptor.Operation.nexus",
      "inner:before:Temporal.Worker.Interceptor.Operation.nexus",
      "inner:after:Temporal.Worker.Interceptor.Operation.nexus:Temporal.Worker.Interceptor.Outcome.succeeded",
      "outer:after:Temporal.Worker.Interceptor.Operation.nexus:Temporal.Worker.Interceptor.Outcome.succeeded",
    ]) "Nexus interceptors did not nest in declaration order"

  let rejected := intercept {
      baseHandlers workflowCalls activityCalls with nexus := some registry
    } #[{
      before := fun operation =>
        if operation == .nexus then pure (.error "draining")
        else pure (.ok ())
    }]
  let some rejectedRegistry := rejected.nexus
    | fail "Nexus rejection removed the handler registry"
  match ← Temporal.Worker.Nexus.dispatch rejectedRegistry {
      variant := some (.start_operation {
        service := "payments"
        operation := "charge"
      })
    } with
  | .error (.handlerFailure failure) =>
      expect (failure.«message» ==
        "Worker interceptor rejected Nexus execution: draining")
        "Nexus rejection lost its classified handler failure"
  | _ => fail "Nexus interceptor rejection escaped dispatch classification"
  expect ((← nexusCalls.get) == 1)
    "rejected Nexus execution reached application code"

def run : IO Unit := do
  testWorkflowOrdering
  testRetainedSessionCoverage
  testActivityRejection
  testContextAwareRetainedCoverage
  testAfterFailureIsolation
  testLocalActivityCoverage
  testNexusCoverage
  IO.println "Temporal Worker interceptor tests passed"

end Temporal.Test.WorkerInterceptor

def main : IO Unit :=
  Temporal.Test.WorkerInterceptor.run
