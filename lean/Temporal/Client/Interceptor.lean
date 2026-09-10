module

public import Temporal.Client.WorkflowClient

public section

/-!
# Client RPC interceptors

This module decorates the complete monomorphic WorkflowService capability used
by the high-level Client and its durable handles. Interceptors therefore see
reconciliation, pagination, Schedule, Update, and ordinary Workflow calls
without changing generated protobuf bindings.
-/

namespace Temporal.ClientInterceptor

inductive Operation where
  | startWorkflow
  | describeNamespace
  | registerNamespace
  | listNamespaces
  | updateNamespace
  | deprecateNamespace
  | getClusterInfo
  | getSystemInfo
  | getSearchAttributes
  | pollWorkflowExecutionTimeSkipping
  | describeWorkflow
  | requestCancelWorkflow
  | getStartEvidence
  | terminateWorkflow
  | resetWorkflow
  | deleteWorkflow
  | pauseWorkflow
  | unpauseWorkflow
  | updateWorkflowOptions
  | startActivityExecution
  | describeActivityExecution
  | pollActivityExecution
  | listActivityExecutions
  | countActivityExecutions
  | requestCancelActivityExecution
  | terminateActivityExecution
  | deleteActivityExecution
  | pauseActivityExecution
  | unpauseActivityExecution
  | resetActivityExecution
  | updateActivityExecutionOptions
  | startNexusOperationExecution
  | describeNexusOperationExecution
  | pollNexusOperationExecution
  | listNexusOperationExecutions
  | countNexusOperationExecutions
  | requestCancelNexusOperationExecution
  | terminateNexusOperationExecution
  | deleteNexusOperationExecution
  | startBatchOperation
  | stopBatchOperation
  | describeBatchOperation
  | listBatchOperations
  | createWorkflowRule
  | describeWorkflowRule
  | deleteWorkflowRule
  | listWorkflowRules
  | triggerWorkflowRule
  | recordWorkerHeartbeat
  | listWorkers
  | describeWorker
  | countWorkers
  | describeTaskQueue
  | listTaskQueuePartitions
  | updateTaskQueueConfig
  | fetchWorkerConfig
  | updateWorkerConfig
  | heartbeatActivity
  | completeActivity
  | failActivity
  | cancelActivity
  | signalWorkflow
  | signalWithStartWorkflow
  | listWorkflowExecutions
  | listArchivedWorkflowExecutions
  | countWorkflowExecutions
  | createSchedule
  | describeSchedule
  | updateSchedule
  | patchSchedule
  | deleteSchedule
  | listSchedules
  | listScheduleMatchingTimes
  | countSchedules
  | createWorkerDeployment
  | describeWorkerDeployment
  | listWorkerDeployments
  | setWorkerDeploymentCurrentVersion
  | setWorkerDeploymentRampingVersion
  | describeWorkerDeploymentVersion
  | createWorkerDeploymentVersion
  | deleteWorkerDeploymentVersion
  | deleteWorkerDeployment
  | setWorkerDeploymentManager
  | updateWorkerDeploymentVersionMetadata
  | updateWorkerDeploymentVersionComputeConfig
  | validateWorkerDeploymentVersionComputeConfig
  | queryWorkflow
  | updateWorkflow
  | updateWithStartWorkflow
  | pollWorkflowUpdate
  | getWorkflowClosePage
  | getWorkflowHistoryPage
  | getWorkflowReverseHistoryPage
deriving BEq, DecidableEq, Repr

inductive Outcome where
  | succeeded
  | failed
deriving BEq, DecidableEq, Repr

/--
One nested client interceptor. `before` may reject an operation before the
transport owns it. `after` is observational: exceptions are isolated so
telemetry cannot replace an SDK result that already exists.
-/
structure Interceptor where
  before : Operation → IO (Except String Unit) := fun _ => pure (.ok ())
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
    (interceptors : Array Interceptor)
    (index : Nat)
    (operation : Operation)
    (reject : String → Error)
    (action : IO (Except Error Result)) : IO (Except Error Result) := do
  let some interceptor := interceptors[index]?
    | action
  match ← safeBefore interceptor operation with
  | .error detail => pure (.error (reject detail))
  | .ok () =>
      let result ← invokeFrom interceptors (index + 1) operation reject action
      safeAfter interceptor operation <|
        match result with | .ok _ => .succeeded | .error _ => .failed
      pure result

private def invoke
    (interceptors : Array Interceptor)
    (operation : Operation)
    (reject : String → Error)
    (action : IO (Except Error Result)) : IO (Except Error Result) :=
  invokeFrom interceptors 0 operation reject action

private def clientReject (detail : String) :
    Temporal.WorkflowClient.Error :=
  .interceptor detail

private def updateReject (detail : String) :
    Temporal.WorkflowClient.UpdateError :=
  .client (.interceptor detail)

private def updateWithStartReject (detail : String) :
    Temporal.WorkflowClient.UpdateWithStartError :=
  .update (.client (.interceptor detail))

/-- Decorate every operation in a WorkflowService capability. -/
def intercept
    (service : Temporal.WorkflowClient.Service)
    (interceptors : Array Interceptor) : Temporal.WorkflowClient.Service := {
  start := fun request =>
    invoke interceptors .startWorkflow clientReject (service.start request)
  startWithCancellation := fun cancellation request =>
    invoke interceptors .startWorkflow clientReject
      (service.startWithCancellation cancellation request)
  namespaceIdentity := fun name =>
    invoke interceptors .describeNamespace clientReject
      (service.namespaceIdentity name)
  registerNamespace := fun cancellation request =>
    invoke interceptors .registerNamespace clientReject
      (service.registerNamespace cancellation request)
  describeNamespace := fun cancellation request =>
    invoke interceptors .describeNamespace clientReject
      (service.describeNamespace cancellation request)
  listNamespaces := fun cancellation request =>
    invoke interceptors .listNamespaces clientReject
      (service.listNamespaces cancellation request)
  updateNamespace := fun cancellation request =>
    invoke interceptors .updateNamespace clientReject
      (service.updateNamespace cancellation request)
  deprecateNamespace := fun cancellation request =>
    invoke interceptors .deprecateNamespace clientReject
      (service.deprecateNamespace cancellation request)
  getClusterInfo := fun cancellation =>
    invoke interceptors .getClusterInfo clientReject
      (service.getClusterInfo cancellation)
  getSystemInfo := fun cancellation =>
    invoke interceptors .getSystemInfo clientReject
      (service.getSystemInfo cancellation)
  getSearchAttributes := fun cancellation =>
    invoke interceptors .getSearchAttributes clientReject
      (service.getSearchAttributes cancellation)
  pollWorkflowExecutionTimeSkipping := fun cancellation request =>
    invoke interceptors .pollWorkflowExecutionTimeSkipping clientReject
      (service.pollWorkflowExecutionTimeSkipping cancellation request)
  describe := fun request =>
    invoke interceptors .describeWorkflow clientReject (service.describe request)
  requestCancel := fun request =>
    invoke interceptors .requestCancelWorkflow clientReject
      (service.requestCancel request)
  describeDetailed := fun request =>
    invoke interceptors .describeWorkflow clientReject
      (service.describeDetailed request)
  getStartEvidence := fun request =>
    invoke interceptors .getStartEvidence clientReject
      (service.getStartEvidence request)
  terminate := fun request =>
    invoke interceptors .terminateWorkflow clientReject
      (service.terminate request)
  reset := fun request =>
    invoke interceptors .resetWorkflow clientReject
      (service.reset request)
  delete := fun request =>
    invoke interceptors .deleteWorkflow clientReject
      (service.delete request)
  pause := fun request =>
    invoke interceptors .pauseWorkflow clientReject (service.pause request)
  unpause := fun request =>
    invoke interceptors .unpauseWorkflow clientReject (service.unpause request)
  updateOptions := fun request =>
    invoke interceptors .updateWorkflowOptions clientReject
      (service.updateOptions request)
  startActivityExecution := fun cancellation request =>
    invoke interceptors .startActivityExecution clientReject
      (service.startActivityExecution cancellation request)
  describeActivityExecution := fun cancellation request =>
    invoke interceptors .describeActivityExecution clientReject
      (service.describeActivityExecution cancellation request)
  pollActivityExecution := fun cancellation request =>
    invoke interceptors .pollActivityExecution clientReject
      (service.pollActivityExecution cancellation request)
  listActivityExecutions := fun cancellation request =>
    invoke interceptors .listActivityExecutions clientReject
      (service.listActivityExecutions cancellation request)
  countActivityExecutions := fun cancellation request =>
    invoke interceptors .countActivityExecutions clientReject
      (service.countActivityExecutions cancellation request)
  requestCancelActivityExecution := fun cancellation request =>
    invoke interceptors .requestCancelActivityExecution clientReject
      (service.requestCancelActivityExecution cancellation request)
  terminateActivityExecution := fun cancellation request =>
    invoke interceptors .terminateActivityExecution clientReject
      (service.terminateActivityExecution cancellation request)
  deleteActivityExecution := fun cancellation request =>
    invoke interceptors .deleteActivityExecution clientReject
      (service.deleteActivityExecution cancellation request)
  pauseActivityExecution := fun cancellation request =>
    invoke interceptors .pauseActivityExecution clientReject
      (service.pauseActivityExecution cancellation request)
  unpauseActivityExecution := fun cancellation request =>
    invoke interceptors .unpauseActivityExecution clientReject
      (service.unpauseActivityExecution cancellation request)
  resetActivityExecution := fun cancellation request =>
    invoke interceptors .resetActivityExecution clientReject
      (service.resetActivityExecution cancellation request)
  updateActivityExecutionOptions := fun cancellation request =>
    invoke interceptors .updateActivityExecutionOptions clientReject
      (service.updateActivityExecutionOptions cancellation request)
  startNexusOperationExecution := fun cancellation request =>
    invoke interceptors .startNexusOperationExecution clientReject
      (service.startNexusOperationExecution cancellation request)
  describeNexusOperationExecution := fun cancellation request =>
    invoke interceptors .describeNexusOperationExecution clientReject
      (service.describeNexusOperationExecution cancellation request)
  pollNexusOperationExecution := fun cancellation request =>
    invoke interceptors .pollNexusOperationExecution clientReject
      (service.pollNexusOperationExecution cancellation request)
  listNexusOperationExecutions := fun cancellation request =>
    invoke interceptors .listNexusOperationExecutions clientReject
      (service.listNexusOperationExecutions cancellation request)
  countNexusOperationExecutions := fun cancellation request =>
    invoke interceptors .countNexusOperationExecutions clientReject
      (service.countNexusOperationExecutions cancellation request)
  requestCancelNexusOperationExecution := fun cancellation request =>
    invoke interceptors .requestCancelNexusOperationExecution clientReject
      (service.requestCancelNexusOperationExecution cancellation request)
  terminateNexusOperationExecution := fun cancellation request =>
    invoke interceptors .terminateNexusOperationExecution clientReject
      (service.terminateNexusOperationExecution cancellation request)
  deleteNexusOperationExecution := fun cancellation request =>
    invoke interceptors .deleteNexusOperationExecution clientReject
      (service.deleteNexusOperationExecution cancellation request)
  startBatchOperation := fun cancellation request =>
    invoke interceptors .startBatchOperation clientReject
      (service.startBatchOperation cancellation request)
  stopBatchOperation := fun cancellation request =>
    invoke interceptors .stopBatchOperation clientReject
      (service.stopBatchOperation cancellation request)
  describeBatchOperation := fun cancellation request =>
    invoke interceptors .describeBatchOperation clientReject
      (service.describeBatchOperation cancellation request)
  listBatchOperations := fun cancellation request =>
    invoke interceptors .listBatchOperations clientReject
      (service.listBatchOperations cancellation request)
  createWorkflowRule := fun cancellation request =>
    invoke interceptors .createWorkflowRule clientReject
      (service.createWorkflowRule cancellation request)
  describeWorkflowRule := fun cancellation request =>
    invoke interceptors .describeWorkflowRule clientReject
      (service.describeWorkflowRule cancellation request)
  deleteWorkflowRule := fun cancellation request =>
    invoke interceptors .deleteWorkflowRule clientReject
      (service.deleteWorkflowRule cancellation request)
  listWorkflowRules := fun cancellation request =>
    invoke interceptors .listWorkflowRules clientReject
      (service.listWorkflowRules cancellation request)
  triggerWorkflowRule := fun cancellation request =>
    invoke interceptors .triggerWorkflowRule clientReject
      (service.triggerWorkflowRule cancellation request)
  recordWorkerHeartbeat := fun cancellation request =>
    invoke interceptors .recordWorkerHeartbeat clientReject
      (service.recordWorkerHeartbeat cancellation request)
  listWorkers := fun cancellation request =>
    invoke interceptors .listWorkers clientReject
      (service.listWorkers cancellation request)
  describeWorker := fun cancellation request =>
    invoke interceptors .describeWorker clientReject
      (service.describeWorker cancellation request)
  countWorkers := fun cancellation request =>
    invoke interceptors .countWorkers clientReject
      (service.countWorkers cancellation request)
  describeTaskQueue := fun cancellation request =>
    invoke interceptors .describeTaskQueue clientReject
      (service.describeTaskQueue cancellation request)
  listTaskQueuePartitions := fun cancellation request =>
    invoke interceptors .listTaskQueuePartitions clientReject
      (service.listTaskQueuePartitions cancellation request)
  updateTaskQueueConfig := fun cancellation request =>
    invoke interceptors .updateTaskQueueConfig clientReject
      (service.updateTaskQueueConfig cancellation request)
  fetchWorkerConfig := fun cancellation request =>
    invoke interceptors .fetchWorkerConfig clientReject
      (service.fetchWorkerConfig cancellation request)
  updateWorkerConfig := fun cancellation request =>
    invoke interceptors .updateWorkerConfig clientReject
      (service.updateWorkerConfig cancellation request)
  heartbeatActivityById := fun cancellation request =>
    invoke interceptors .heartbeatActivity clientReject
      (service.heartbeatActivityById cancellation request)
  completeActivityById := fun cancellation request =>
    invoke interceptors .completeActivity clientReject
      (service.completeActivityById cancellation request)
  failActivityById := fun cancellation request =>
    invoke interceptors .failActivity clientReject
      (service.failActivityById cancellation request)
  cancelActivityById := fun cancellation request =>
    invoke interceptors .cancelActivity clientReject
      (service.cancelActivityById cancellation request)
  heartbeatActivity := fun cancellation request =>
    invoke interceptors .heartbeatActivity clientReject
      (service.heartbeatActivity cancellation request)
  completeActivity := fun cancellation request =>
    invoke interceptors .completeActivity clientReject
      (service.completeActivity cancellation request)
  failActivity := fun cancellation request =>
    invoke interceptors .failActivity clientReject
      (service.failActivity cancellation request)
  cancelActivity := fun cancellation request =>
    invoke interceptors .cancelActivity clientReject
      (service.cancelActivity cancellation request)
  signal := fun request =>
    invoke interceptors .signalWorkflow clientReject (service.signal request)
  signalWithStart := fun request =>
    invoke interceptors .signalWithStartWorkflow clientReject
      (service.signalWithStart request)
  listWorkflowExecutions := fun cancellation request =>
    invoke interceptors .listWorkflowExecutions clientReject
      (service.listWorkflowExecutions cancellation request)
  listArchivedWorkflowExecutions := fun cancellation request =>
    invoke interceptors .listArchivedWorkflowExecutions clientReject
      (service.listArchivedWorkflowExecutions cancellation request)
  countWorkflowExecutions := fun cancellation request =>
    invoke interceptors .countWorkflowExecutions clientReject
      (service.countWorkflowExecutions cancellation request)
  createSchedule := fun cancellation request =>
    invoke interceptors .createSchedule clientReject
      (service.createSchedule cancellation request)
  describeSchedule := fun cancellation request =>
    invoke interceptors .describeSchedule clientReject
      (service.describeSchedule cancellation request)
  updateSchedule := fun cancellation request =>
    invoke interceptors .updateSchedule clientReject
      (service.updateSchedule cancellation request)
  patchSchedule := fun cancellation request =>
    invoke interceptors .patchSchedule clientReject
      (service.patchSchedule cancellation request)
  deleteSchedule := fun cancellation request =>
    invoke interceptors .deleteSchedule clientReject
      (service.deleteSchedule cancellation request)
  listSchedules := fun cancellation request =>
    invoke interceptors .listSchedules clientReject
      (service.listSchedules cancellation request)
  listScheduleMatchingTimes := fun cancellation request =>
    invoke interceptors .listScheduleMatchingTimes clientReject
      (service.listScheduleMatchingTimes cancellation request)
  countSchedules := fun cancellation request =>
    invoke interceptors .countSchedules clientReject
      (service.countSchedules cancellation request)
  createWorkerDeployment := fun cancellation request =>
    invoke interceptors .createWorkerDeployment clientReject
      (service.createWorkerDeployment cancellation request)
  describeWorkerDeployment := fun cancellation request =>
    invoke interceptors .describeWorkerDeployment clientReject
      (service.describeWorkerDeployment cancellation request)
  listWorkerDeployments := fun cancellation request =>
    invoke interceptors .listWorkerDeployments clientReject
      (service.listWorkerDeployments cancellation request)
  setWorkerDeploymentCurrentVersion := fun cancellation request =>
    invoke interceptors .setWorkerDeploymentCurrentVersion clientReject
      (service.setWorkerDeploymentCurrentVersion cancellation request)
  setWorkerDeploymentRampingVersion := fun cancellation request =>
    invoke interceptors .setWorkerDeploymentRampingVersion clientReject
      (service.setWorkerDeploymentRampingVersion cancellation request)
  describeWorkerDeploymentVersion := fun cancellation request =>
    invoke interceptors .describeWorkerDeploymentVersion clientReject
      (service.describeWorkerDeploymentVersion cancellation request)
  createWorkerDeploymentVersion := fun cancellation request =>
    invoke interceptors .createWorkerDeploymentVersion clientReject
      (service.createWorkerDeploymentVersion cancellation request)
  deleteWorkerDeploymentVersion := fun cancellation request =>
    invoke interceptors .deleteWorkerDeploymentVersion clientReject
      (service.deleteWorkerDeploymentVersion cancellation request)
  deleteWorkerDeployment := fun cancellation request =>
    invoke interceptors .deleteWorkerDeployment clientReject
      (service.deleteWorkerDeployment cancellation request)
  setWorkerDeploymentManager := fun cancellation request =>
    invoke interceptors .setWorkerDeploymentManager clientReject
      (service.setWorkerDeploymentManager cancellation request)
  updateWorkerDeploymentVersionMetadata := fun cancellation request =>
    invoke interceptors .updateWorkerDeploymentVersionMetadata clientReject
      (service.updateWorkerDeploymentVersionMetadata cancellation request)
  updateWorkerDeploymentVersionComputeConfig := fun cancellation request =>
    invoke interceptors .updateWorkerDeploymentVersionComputeConfig clientReject
      (service.updateWorkerDeploymentVersionComputeConfig cancellation request)
  validateWorkerDeploymentVersionComputeConfig := fun cancellation request =>
    invoke interceptors .validateWorkerDeploymentVersionComputeConfig clientReject
      (service.validateWorkerDeploymentVersionComputeConfig cancellation request)
  query := fun cancellation request =>
    invoke interceptors .queryWorkflow clientReject
      (service.query cancellation request)
  updateWorkflowExecution := fun cancellation request =>
    invoke interceptors .updateWorkflow updateReject
      (service.updateWorkflowExecution cancellation request)
  executeUpdateWithStart := fun cancellation request =>
    invoke interceptors .updateWithStartWorkflow updateWithStartReject
      (service.executeUpdateWithStart cancellation request)
  pollWorkflowExecutionUpdate := fun cancellation request =>
    invoke interceptors .pollWorkflowUpdate updateReject
      (service.pollWorkflowExecutionUpdate cancellation request)
  getClosePage := fun cancellation request =>
    invoke interceptors .getWorkflowClosePage clientReject
      (service.getClosePage cancellation request)
  getHistoryPage := fun cancellation request =>
    invoke interceptors .getWorkflowHistoryPage clientReject
      (service.getHistoryPage cancellation request)
  getReverseHistoryPage := fun cancellation request =>
    invoke interceptors .getWorkflowReverseHistoryPage clientReject
      (service.getReverseHistoryPage cancellation request)
}

end Temporal.ClientInterceptor
