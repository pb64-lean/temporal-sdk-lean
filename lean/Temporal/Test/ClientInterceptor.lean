import Temporal.Client.Interceptor

namespace Temporal.Test.ClientInterceptor

open Temporal.ClientInterceptor
open Temporal.WorkflowClient

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def append (events : IO.Ref (Array String)) (event : String) : IO Unit :=
  events.modify (·.push event)

private def baseService
    (starts : IO.Ref Nat)
    (signals : IO.Ref Nat) : Service := {
  start := fun request => do
    starts.modify (· + 1)
    pure (.ok {
      workflowId := request.workflow_id
      runId := "run-1"
    })
  describe := fun request => pure (.ok {
    workflowId := request.execution.map (·.workflow_id) |>.getD ""
    runId := request.execution.map (·.run_id) |>.getD ""
  })
  requestCancel := fun _ => pure (.ok ())
  signal := fun _ => do
    signals.modify (· + 1)
    pure (.ok ())
  getClosePage := fun _ _ => pure (.error (.transport .channelClosed))
}

private def recording
    (name : String) (events : IO.Ref (Array String)) : Interceptor := {
  before := fun operation => do
    append events s!"{name}:before:{repr operation}"
    pure (.ok ())
  after := fun operation outcome =>
    append events s!"{name}:after:{repr operation}:{repr outcome}"
}

private def testNestedOrdering : IO Unit := do
  let events ← IO.mkRef #[]
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let service := intercept (baseService starts signals) #[
    recording "outer" events,
    recording "inner" events,
  ]
  let result ← service.start { workflow_id := "workflow-1" }
  expect result.isOk "intercepted Start did not preserve success"
  expect ((← starts.get) == 1) "intercepted Start changed transport cardinality"
  expect ((← events.get) == #[
      "outer:before:Temporal.ClientInterceptor.Operation.startWorkflow",
      "inner:before:Temporal.ClientInterceptor.Operation.startWorkflow",
      "inner:after:Temporal.ClientInterceptor.Operation.startWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
      "outer:after:Temporal.ClientInterceptor.Operation.startWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "client interceptors did not nest in declaration order"

private def testRejectionAndOuterUnwind : IO Unit := do
  let events ← IO.mkRef #[]
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let rejectSignal : Interceptor := {
    before := fun operation =>
      if operation == .signalWorkflow then pure (.error "policy denied signal")
      else pure (.ok ())
  }
  let service := intercept (baseService starts signals) #[
    recording "outer" events,
    rejectSignal,
    recording "unreached" events,
  ]
  match ← service.signal {} with
  | .error (.interceptor "policy denied signal") => pure ()
  | _ => fail "interceptor rejection lost its typed client error"
  expect ((← signals.get) == 0) "rejected operation reached transport"
  expect ((← events.get) == #[
      "outer:before:Temporal.ClientInterceptor.Operation.signalWorkflow",
      "outer:after:Temporal.ClientInterceptor.Operation.signalWorkflow:Temporal.ClientInterceptor.Outcome.failed",
    ]) "rejection did not unwind only entered outer interceptors"

private def testAfterFailureIsolation : IO Unit := do
  let events ← IO.mkRef #[]
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let brokenAfter : Interceptor := {
    after := fun _ _ => throw (IO.userError "telemetry sink unavailable")
  }
  let service := intercept (baseService starts signals) #[
    brokenAfter,
    recording "inner" events,
  ]
  let result ← service.start { workflow_id := "workflow-2" }
  expect result.isOk "after-hook exception replaced successful SDK result"
  expect ((← events.get).size == 2)
    "inner interceptor did not complete around isolated after-hook failure"

private def testTypedUpdateRejections : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let rejectAll : Interceptor := {
    before := fun _ => pure (.error "maintenance")
  }
  let service := intercept (baseService starts signals) #[rejectAll]
  let cancellation ← Temporal.Cancellation.create
  match ← service.updateWorkflowExecution cancellation {} with
  | .error (.client (.interceptor "maintenance")) => pure ()
  | _ => fail "Update interceptor rejection used the wrong error boundary"
  match ← service.executeUpdateWithStart cancellation {} with
  | .error (.update (.client (.interceptor "maintenance"))) => pure ()
  | _ => fail "Update-With-Start rejection used the wrong error boundary"

private def testResetCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    reset := fun _ => pure (.ok "run-reset")
  } #[recording "trace" events]
  match ← service.reset {} with
  | .ok "run-reset" => pure ()
  | _ => fail "intercepted Reset changed its new run identity"
  expect ((← events.get) == #[
      "trace:before:Temporal.ClientInterceptor.Operation.resetWorkflow",
      "trace:after:Temporal.ClientInterceptor.Operation.resetWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "Reset did not traverse the Client interceptor chain"

private def testHistoryPageCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    getHistoryPage := fun _ _ => pure (.ok {
      events := #[]
      nextPageToken := ByteArray.empty
    })
    getReverseHistoryPage := fun _ _ => pure (.ok {
      events := #[]
      nextPageToken := ByteArray.empty
    })
  } #[recording "trace" events]
  let cancellation ← Temporal.Cancellation.create
  expect (← service.getHistoryPage cancellation {}).isOk
    "intercepted full History page lost success"
  expect (← service.getReverseHistoryPage cancellation {}).isOk
    "intercepted reverse History page lost success"
  expect ((← events.get) == #[
      "trace:before:Temporal.ClientInterceptor.Operation.getWorkflowHistoryPage",
      "trace:after:Temporal.ClientInterceptor.Operation.getWorkflowHistoryPage:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.getWorkflowReverseHistoryPage",
      "trace:after:Temporal.ClientInterceptor.Operation.getWorkflowReverseHistoryPage:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "History pages did not traverse the Client interceptor chain"

private def testDeleteCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    delete := fun _ => pure (.ok ())
  } #[recording "trace" events]
  expect (← service.delete {}).isOk
    "intercepted Delete lost success"
  expect ((← events.get) == #[
      "trace:before:Temporal.ClientInterceptor.Operation.deleteWorkflow",
      "trace:after:Temporal.ClientInterceptor.Operation.deleteWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "Delete did not traverse the Client interceptor chain"

private def testWorkflowPauseCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    pause := fun _ => pure (.ok ())
    unpause := fun _ => pure (.ok ())
    updateOptions := fun _ => pure (.ok {})
  } #[recording "trace" events]
  expect (← service.pause {}).isOk "intercepted Pause lost success"
  expect (← service.unpause {}).isOk "intercepted Unpause lost success"
  expect (← service.updateOptions {}).isOk
    "intercepted Workflow options update lost success"
  expect ((← events.get) == #[
      "trace:before:Temporal.ClientInterceptor.Operation.pauseWorkflow",
      "trace:after:Temporal.ClientInterceptor.Operation.pauseWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.unpauseWorkflow",
      "trace:after:Temporal.ClientInterceptor.Operation.unpauseWorkflow:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.updateWorkflowOptions",
      "trace:after:Temporal.ClientInterceptor.Operation.updateWorkflowOptions:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "Pause/Unpause did not traverse the Client interceptor chain"

private def testAsyncActivityCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    heartbeatActivityById := fun _ _ => pure (.ok {})
    completeActivityById := fun _ _ => pure (.ok ())
    failActivityById := fun _ _ => pure (.ok {})
    cancelActivityById := fun _ _ => pure (.ok ())
    heartbeatActivity := fun _ _ => pure (.ok {})
    completeActivity := fun _ _ => pure (.ok ())
    failActivity := fun _ _ => pure (.ok {})
    cancelActivity := fun _ _ => pure (.ok ())
  } #[recording "trace" events]
  let cancellation ← Temporal.Cancellation.create
  expect (← service.heartbeatActivityById cancellation {}).isOk
    "intercepted Activity heartbeat lost success"
  expect (← service.completeActivityById cancellation {}).isOk
    "intercepted Activity completion lost success"
  expect (← service.failActivityById cancellation {}).isOk
    "intercepted Activity failure lost success"
  expect (← service.cancelActivityById cancellation {}).isOk
    "intercepted Activity cancellation lost success"
  expect (← service.heartbeatActivity cancellation {}).isOk
    "intercepted token Activity heartbeat lost success"
  expect (← service.completeActivity cancellation {}).isOk
    "intercepted token Activity completion lost success"
  expect (← service.failActivity cancellation {}).isOk
    "intercepted token Activity failure lost success"
  expect (← service.cancelActivity cancellation {}).isOk
    "intercepted token Activity cancellation lost success"
  expect ((← events.get) == #[
      "trace:before:Temporal.ClientInterceptor.Operation.heartbeatActivity",
      "trace:after:Temporal.ClientInterceptor.Operation.heartbeatActivity:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.completeActivity",
      "trace:after:Temporal.ClientInterceptor.Operation.completeActivity:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.failActivity",
      "trace:after:Temporal.ClientInterceptor.Operation.failActivity:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.cancelActivity",
      "trace:after:Temporal.ClientInterceptor.Operation.cancelActivity:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.heartbeatActivity",
      "trace:after:Temporal.ClientInterceptor.Operation.heartbeatActivity:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.completeActivity",
      "trace:after:Temporal.ClientInterceptor.Operation.completeActivity:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.failActivity",
      "trace:after:Temporal.ClientInterceptor.Operation.failActivity:Temporal.ClientInterceptor.Outcome.succeeded",
      "trace:before:Temporal.ClientInterceptor.Operation.cancelActivity",
      "trace:after:Temporal.ClientInterceptor.Operation.cancelActivity:Temporal.ClientInterceptor.Outcome.succeeded",
    ]) "asynchronous Activity calls did not traverse the Client interceptor chain"

private def testStandaloneActivityCoverage : IO Unit := do
  let starts ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let service := intercept {
    baseService starts signals with
    startActivityExecution := fun _ _ => pure (.ok {})
    describeActivityExecution := fun _ _ => pure (.ok {})
    pollActivityExecution := fun _ _ => pure (.ok {})
    listActivityExecutions := fun _ _ => pure (.ok {})
    countActivityExecutions := fun _ _ => pure (.ok {})
    requestCancelActivityExecution := fun _ _ => pure (.ok ())
    terminateActivityExecution := fun _ _ => pure (.ok ())
    deleteActivityExecution := fun _ _ => pure (.ok ())
    pauseActivityExecution := fun _ _ => pure (.ok ())
    unpauseActivityExecution := fun _ _ => pure (.ok ())
    resetActivityExecution := fun _ _ => pure (.ok ())
    updateActivityExecutionOptions := fun _ _ => pure (.ok {})
    startNexusOperationExecution := fun _ _ => pure (.ok {})
    describeNexusOperationExecution := fun _ _ => pure (.ok {})
    pollNexusOperationExecution := fun _ _ => pure (.ok {})
    listNexusOperationExecutions := fun _ _ => pure (.ok {})
    countNexusOperationExecutions := fun _ _ => pure (.ok {})
    requestCancelNexusOperationExecution := fun _ _ => pure (.ok ())
    terminateNexusOperationExecution := fun _ _ => pure (.ok ())
    deleteNexusOperationExecution := fun _ _ => pure (.ok ())
    startBatchOperation := fun _ _ => pure (.ok ())
    stopBatchOperation := fun _ _ => pure (.ok ())
    describeBatchOperation := fun _ _ => pure (.ok {})
    listBatchOperations := fun _ _ => pure (.ok {})
    createWorkflowRule := fun _ _ => pure (.ok {})
    describeWorkflowRule := fun _ _ => pure (.ok {})
    deleteWorkflowRule := fun _ _ => pure (.ok ())
    listWorkflowRules := fun _ _ => pure (.ok {})
    triggerWorkflowRule := fun _ _ => pure (.ok {})
    recordWorkerHeartbeat := fun _ _ => pure (.ok ())
    listWorkers := fun _ _ => pure (.ok {})
    describeWorker := fun _ _ => pure (.ok {})
    countWorkers := fun _ _ => pure (.ok {})
    registerNamespace := fun _ _ => pure (.ok ())
    describeNamespace := fun _ _ => pure (.ok {})
    listNamespaces := fun _ _ => pure (.ok {})
    updateNamespace := fun _ _ => pure (.ok {})
    deprecateNamespace := fun _ _ => pure (.ok ())
    describeTaskQueue := fun _ _ => pure (.ok {})
    listTaskQueuePartitions := fun _ _ => pure (.ok {})
    updateTaskQueueConfig := fun _ _ => pure (.ok {})
    fetchWorkerConfig := fun _ _ => pure (.ok {})
    updateWorkerConfig := fun _ _ => pure (.ok {})
    setWorkerDeploymentManager := fun _ _ => pure (.ok {})
    updateWorkerDeploymentVersionMetadata := fun _ _ => pure (.ok {})
    updateWorkerDeploymentVersionComputeConfig := fun _ _ => pure (.ok ())
    validateWorkerDeploymentVersionComputeConfig := fun _ _ => pure (.ok ())
    getClusterInfo := fun _ => pure (.ok {})
    getSystemInfo := fun _ => pure (.ok {})
    getSearchAttributes := fun _ => pure (.ok {})
    pollWorkflowExecutionTimeSkipping := fun _ _ => pure (.ok {})
    listArchivedWorkflowExecutions := fun _ _ => pure (.ok {})
  } #[recording "trace" events]
  let cancellation ← Temporal.Cancellation.create
  expect (← service.startActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Start lost success"
  expect (← service.describeActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Describe lost success"
  expect (← service.pollActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Poll lost success"
  expect (← service.listActivityExecutions cancellation {}).isOk
    "intercepted standalone Activity List lost success"
  expect (← service.countActivityExecutions cancellation {}).isOk
    "intercepted standalone Activity Count lost success"
  expect (← service.requestCancelActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Cancel lost success"
  expect (← service.terminateActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Terminate lost success"
  expect (← service.deleteActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Delete lost success"
  expect (← service.pauseActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Pause lost success"
  expect (← service.unpauseActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Unpause lost success"
  expect (← service.resetActivityExecution cancellation {}).isOk
    "intercepted standalone Activity Reset lost success"
  expect (← service.updateActivityExecutionOptions cancellation {}).isOk
    "intercepted standalone Activity options update lost success"
  expect (← service.startNexusOperationExecution cancellation {}).isOk
    "intercepted Nexus operation Start lost success"
  expect (← service.describeNexusOperationExecution cancellation {}).isOk
    "intercepted Nexus operation Describe lost success"
  expect (← service.pollNexusOperationExecution cancellation {}).isOk
    "intercepted Nexus operation Poll lost success"
  expect (← service.listNexusOperationExecutions cancellation {}).isOk
    "intercepted Nexus operation List lost success"
  expect (← service.countNexusOperationExecutions cancellation {}).isOk
    "intercepted Nexus operation Count lost success"
  expect (← service.requestCancelNexusOperationExecution cancellation {}).isOk
    "intercepted Nexus operation Cancel lost success"
  expect (← service.terminateNexusOperationExecution cancellation {}).isOk
    "intercepted Nexus operation Terminate lost success"
  expect (← service.deleteNexusOperationExecution cancellation {}).isOk
    "intercepted Nexus operation Delete lost success"
  expect (← service.startBatchOperation cancellation {}).isOk
    "intercepted Batch Start lost success"
  expect (← service.stopBatchOperation cancellation {}).isOk
    "intercepted Batch Stop lost success"
  expect (← service.describeBatchOperation cancellation {}).isOk
    "intercepted Batch Describe lost success"
  expect (← service.listBatchOperations cancellation {}).isOk
    "intercepted Batch List lost success"
  expect (← service.createWorkflowRule cancellation {}).isOk
    "intercepted Workflow Rule Create lost success"
  expect (← service.describeWorkflowRule cancellation {}).isOk
    "intercepted Workflow Rule Describe lost success"
  expect (← service.deleteWorkflowRule cancellation {}).isOk
    "intercepted Workflow Rule Delete lost success"
  expect (← service.listWorkflowRules cancellation {}).isOk
    "intercepted Workflow Rule List lost success"
  expect (← service.triggerWorkflowRule cancellation {}).isOk
    "intercepted Workflow Rule Trigger lost success"
  expect (← service.recordWorkerHeartbeat cancellation {}).isOk
    "intercepted Worker heartbeat lost success"
  expect (← service.listWorkers cancellation {}).isOk
    "intercepted Worker List lost success"
  expect (← service.describeWorker cancellation {}).isOk
    "intercepted Worker Describe lost success"
  expect (← service.countWorkers cancellation {}).isOk
    "intercepted Worker Count lost success"
  expect (← service.registerNamespace cancellation {}).isOk
    "intercepted Namespace Register lost success"
  expect (← service.describeNamespace cancellation { «namespace» := "default" }).isOk
    "intercepted Namespace Describe lost success"
  expect (← service.listNamespaces cancellation {}).isOk
    "intercepted Namespace List lost success"
  expect (← service.updateNamespace cancellation {}).isOk
    "intercepted Namespace Update lost success"
  expect (← service.deprecateNamespace cancellation {}).isOk
    "intercepted Namespace Deprecate lost success"
  expect (← service.describeTaskQueue cancellation {}).isOk
    "intercepted Task Queue Describe lost success"
  expect (← service.listTaskQueuePartitions cancellation {}).isOk
    "intercepted Task Queue partitions lost success"
  expect (← service.updateTaskQueueConfig cancellation {}).isOk
    "intercepted Task Queue config update lost success"
  expect (← service.fetchWorkerConfig cancellation {}).isOk
    "intercepted Worker config Fetch lost success"
  expect (← service.updateWorkerConfig cancellation {}).isOk
    "intercepted Worker config Update lost success"
  expect (← service.setWorkerDeploymentManager cancellation {}).isOk
    "intercepted Worker Deployment manager lost success"
  expect (← service.updateWorkerDeploymentVersionMetadata cancellation {}).isOk
    "intercepted Worker Deployment metadata lost success"
  expect (← service.updateWorkerDeploymentVersionComputeConfig cancellation {}).isOk
    "intercepted Worker Deployment compute update lost success"
  expect (← service.validateWorkerDeploymentVersionComputeConfig cancellation {}).isOk
    "intercepted Worker Deployment compute validation lost success"
  expect (← service.getClusterInfo cancellation).isOk
    "intercepted Cluster Info lost success"
  expect (← service.getSystemInfo cancellation).isOk
    "intercepted System Info lost success"
  expect (← service.getSearchAttributes cancellation).isOk
    "intercepted Search Attribute catalog lost success"
  expect (← service.pollWorkflowExecutionTimeSkipping cancellation {}).isOk
    "intercepted time-skipping Poll lost success"
  expect (← service.listArchivedWorkflowExecutions cancellation {}).isOk
    "intercepted archived visibility List lost success"
  let observed ← events.get
  expect (observed.size == 104)
    "standalone execution calls did not all traverse both interceptor phases"
  for operation in #[
      "startActivityExecution", "describeActivityExecution",
      "pollActivityExecution", "listActivityExecutions",
      "countActivityExecutions", "requestCancelActivityExecution",
      "terminateActivityExecution", "deleteActivityExecution",
      "pauseActivityExecution", "unpauseActivityExecution",
      "resetActivityExecution", "updateActivityExecutionOptions",
      "startNexusOperationExecution", "describeNexusOperationExecution",
      "pollNexusOperationExecution", "listNexusOperationExecutions",
      "countNexusOperationExecutions", "requestCancelNexusOperationExecution",
      "terminateNexusOperationExecution", "deleteNexusOperationExecution",
      "startBatchOperation", "stopBatchOperation", "describeBatchOperation",
      "listBatchOperations", "createWorkflowRule", "describeWorkflowRule",
      "deleteWorkflowRule", "listWorkflowRules", "triggerWorkflowRule",
      "recordWorkerHeartbeat", "listWorkers", "describeWorker", "countWorkers",
      "registerNamespace", "describeNamespace", "listNamespaces",
      "updateNamespace", "deprecateNamespace", "describeTaskQueue",
      "listTaskQueuePartitions", "updateTaskQueueConfig", "fetchWorkerConfig",
      "updateWorkerConfig", "setWorkerDeploymentManager",
      "updateWorkerDeploymentVersionMetadata",
      "updateWorkerDeploymentVersionComputeConfig",
      "validateWorkerDeploymentVersionComputeConfig", "getClusterInfo",
      "getSystemInfo", "getSearchAttributes", "pollWorkflowExecutionTimeSkipping",
      "listArchivedWorkflowExecutions"] do
    expect (observed.contains
      s!"trace:before:Temporal.ClientInterceptor.Operation.{operation}")
      s!"standalone Activity operation {operation} bypassed interception"

def run : IO Unit := do
  testNestedOrdering
  testRejectionAndOuterUnwind
  testAfterFailureIsolation
  testTypedUpdateRejections
  testResetCoverage
  testHistoryPageCoverage
  testDeleteCoverage
  testWorkflowPauseCoverage
  testAsyncActivityCoverage
  testStandaloneActivityCoverage
  IO.println "Temporal client interceptor tests passed"

end Temporal.Test.ClientInterceptor

def main : IO Unit :=
  Temporal.Test.ClientInterceptor.run
