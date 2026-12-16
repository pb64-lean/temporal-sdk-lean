module

public import Temporal.Client.AsyncActivityHandle
public import Temporal.Client.ExactStart
public import Temporal.Client.Interceptor
public import Temporal.Client.WorkflowHandle
public import Temporal.Activity
public import Temporal.Nexus
public import Temporal.Workflow.Definition

public section

/-!
# High-level Temporal Client façade

This module builds typed Workflow start and execute operations on the existing
`WorkflowClient`, `ExactStart`, and `WorkflowHandle` layers.  It owns no socket,
channel, or reconnect loop.  Production construction probes the configured
namespace identity and then delegates every compound exact-start attempt to
the existing generation-scoped service owner.

The façade owns start, result retrieval, and bounded visibility listing/count.
Its Start handles anchor result traversal at one exact reconciled run while
using the service's current-run selector for lifecycle interactions, Queries,
and correlated Workflow Update start/poll/execute operations.
-/

namespace Temporal.Client

abbrev WireClient := Temporal.WorkflowClient.Client
abbrev Service := Temporal.WorkflowClient.Service
abbrev StartRequest := Temporal.WorkflowClient.StartRequest
abbrev SignalWithStartRequest := Temporal.WorkflowClient.SignalWithStartRequest
abbrev UpdateWithStartRequest :=
  Temporal.WorkflowClient.UpdateWithStartRequest
abbrev ClientError := Temporal.WorkflowClient.Error
abbrev UpdateWithStartError := Temporal.WorkflowClient.UpdateWithStartError
abbrev WorkflowExecutionInfo := Temporal.WorkflowClient.WorkflowExecutionInfo
abbrev ListWorkflowExecutionsResponse :=
  Temporal.WorkflowClient.ListResponse
abbrev ListArchivedWorkflowExecutionsResponse :=
  Temporal.WorkflowClient.ListArchivedResponse
abbrev CountWorkflowExecutionsResponse :=
  Temporal.WorkflowClient.CountResponse
abbrev Schedule := _root_.temporal.api.schedule.v1.Schedule
abbrev SchedulePatch := _root_.temporal.api.schedule.v1.SchedulePatch
abbrev ScheduleDescription := Temporal.WorkflowClient.DescribeScheduleResponse
abbrev ScheduleListEntry := _root_.temporal.api.schedule.v1.ScheduleListEntry
abbrev ListSchedulesResponse := Temporal.WorkflowClient.ListSchedulesResponse
abbrev CountSchedulesResponse := Temporal.WorkflowClient.CountSchedulesResponse
abbrev Timestamp := _root_.google.protobuf.Timestamp
abbrev ScheduleAction := _root_.temporal.api.schedule.v1.ScheduleAction
abbrev Duration := _root_.google.protobuf.Duration
abbrev RetryPolicy := _root_.temporal.api.common.v1.RetryPolicy
abbrev Header := _root_.temporal.api.common.v1.Header
abbrev Memo := _root_.temporal.api.common.v1.Memo
abbrev SearchAttributes := _root_.temporal.api.common.v1.SearchAttributes
abbrev Callback := _root_.temporal.api.common.v1.Callback
abbrev Link := _root_.temporal.api.common.v1.Link
abbrev UserMetadata := _root_.temporal.api.sdk.v1.UserMetadata
abbrev VersioningOverride :=
  _root_.temporal.api.workflow.v1.VersioningOverride
abbrev Priority := _root_.temporal.api.common.v1.Priority
abbrev TimeSkippingConfig :=
  _root_.temporal.api.common.v1.TimeSkippingConfig
abbrev WorkflowIdReusePolicy :=
  _root_.temporal.api.enums.v1.WorkflowIdReusePolicy
abbrev WorkflowIdConflictPolicy :=
  _root_.temporal.api.enums.v1.WorkflowIdConflictPolicy
abbrev OnConflictOptions := _root_.temporal.api.workflow.v1.OnConflictOptions
abbrev ActivityOnConflictOptions :=
  _root_.temporal.api.common.v1.OnConflictOptions
abbrev ActivityIdReusePolicy :=
  _root_.temporal.api.enums.v1.ActivityIdReusePolicy
abbrev ActivityIdConflictPolicy :=
  _root_.temporal.api.enums.v1.ActivityIdConflictPolicy
abbrev ActivityExecutionInfo :=
  _root_.temporal.api.activity.v1.ActivityExecutionInfo
abbrev ActivityExecutionDescription :=
  Temporal.WorkflowClient.DescribeActivityExecutionResponse
abbrev ListActivityExecutionsResponse :=
  Temporal.WorkflowClient.ListActivityExecutionsResponse
abbrev CountActivityExecutionsResponse :=
  Temporal.WorkflowClient.CountActivityExecutionsResponse
abbrev ActivityExecutionOptions := _root_.temporal.api.activity.v1.ActivityOptions
abbrev UpdateActivityExecutionOptionsResponse :=
  Temporal.WorkflowClient.UpdateActivityExecutionOptionsResponse
abbrev NexusOperationIdReusePolicy :=
  _root_.temporal.api.enums.v1.NexusOperationIdReusePolicy
abbrev NexusOperationIdConflictPolicy :=
  _root_.temporal.api.enums.v1.NexusOperationIdConflictPolicy
abbrev NexusOperationExecutionDescription :=
  Temporal.WorkflowClient.DescribeNexusOperationExecutionResponse
abbrev ListNexusOperationExecutionsResponse :=
  Temporal.WorkflowClient.ListNexusOperationExecutionsResponse
abbrev CountNexusOperationExecutionsResponse :=
  Temporal.WorkflowClient.CountNexusOperationExecutionsResponse
abbrev Execution := _root_.temporal.api.common.v1.Execution
abbrev BatchOperationDescription :=
  Temporal.WorkflowClient.DescribeBatchOperationResponse
abbrev ListBatchOperationsResponse :=
  Temporal.WorkflowClient.ListBatchOperationsResponse
abbrev BatchTermination := _root_.temporal.api.batch.v1.BatchOperationTermination
abbrev BatchSignal := _root_.temporal.api.batch.v1.BatchOperationSignal
abbrev BatchReset := _root_.temporal.api.batch.v1.BatchOperationReset
abbrev BatchUpdateWorkflowOptions :=
  _root_.temporal.api.batch.v1.BatchOperationUpdateWorkflowExecutionOptions
abbrev BatchUnpauseActivities :=
  _root_.temporal.api.batch.v1.BatchOperationUnpauseActivities
abbrev BatchResetActivities :=
  _root_.temporal.api.batch.v1.BatchOperationResetActivities
abbrev BatchUpdateActivityOptions :=
  _root_.temporal.api.batch.v1.BatchOperationUpdateActivityOptions
abbrev WorkflowRuleSpec := _root_.temporal.api.rules.v1.WorkflowRuleSpec
abbrev WorkflowRule := _root_.temporal.api.rules.v1.WorkflowRule
abbrev WorkflowExecution := _root_.temporal.api.common.v1.WorkflowExecution
abbrev TriggerWorkflowRuleResponse :=
  Temporal.WorkflowClient.TriggerWorkflowRuleResponse
abbrev WorkerHeartbeat := _root_.temporal.api.worker.v1.WorkerHeartbeat
abbrev WorkerInfo := _root_.temporal.api.worker.v1.WorkerInfo
abbrev WorkerListInfo := _root_.temporal.api.worker.v1.WorkerListInfo
abbrev WorkerCountResponse := Temporal.WorkflowClient.CountWorkersResponse
abbrev NamespaceDescription := Temporal.WorkflowClient.DescribeNamespaceResponse
abbrev NamespaceFilter := _root_.temporal.api.namespace.v1.NamespaceFilter
abbrev RegisterNamespaceRequest := Temporal.WorkflowClient.RegisterNamespaceRequest
abbrev UpdateNamespaceRequest := Temporal.WorkflowClient.UpdateNamespaceRequest
abbrev UpdateNamespaceResponse := Temporal.WorkflowClient.UpdateNamespaceResponse
abbrev TaskQueueType := _root_.temporal.api.enums.v1.TaskQueueType
abbrev TaskQueueDescription := Temporal.WorkflowClient.DescribeTaskQueueResponse
abbrev TaskQueuePartitions := Temporal.WorkflowClient.ListTaskQueuePartitionsResponse
abbrev UpdateTaskQueueConfigRequest :=
  Temporal.WorkflowClient.UpdateTaskQueueConfigRequest
abbrev UpdateTaskQueueConfigResponse :=
  Temporal.WorkflowClient.UpdateTaskQueueConfigResponse
abbrev WorkerConfig := _root_.temporal.api.sdk.v1.WorkerConfig
abbrev WorkerSelector := _root_.temporal.api.common.v1.WorkerSelector
abbrev WorkerDeploymentVersionMetadataUpdate :=
  Temporal.WorkflowClient.UpdateWorkerDeploymentVersionMetadataRequest
abbrev WorkerDeploymentVersionComputeConfigUpdate :=
  Temporal.WorkflowClient.UpdateWorkerDeploymentVersionComputeConfigRequest
abbrev WorkerDeploymentVersionComputeConfigValidation :=
  Temporal.WorkflowClient.ValidateWorkerDeploymentVersionComputeConfigRequest
abbrev WorkerDeploymentVersionMetadata :=
  _root_.temporal.api.deployment.v1.VersionMetadata
abbrev ClusterInfo := Temporal.WorkflowClient.GetClusterInfoResponse
abbrev SystemInfo := Temporal.WorkflowClient.GetSystemInfoResponse
abbrev SearchAttributeCatalog := Temporal.WorkflowClient.GetSearchAttributesResponse

inductive Field where
  | temporalNamespace
  | defaultTaskQueue
  | identity
  | workflowType
  | workflowId
  | taskQueue
  | signalName
  | requestId
  | scheduleId
  | workerDeploymentName
  | workerBuildId
  | activityType
  | activityId
  | nexusEndpoint
  | nexusService
  | nexusOperation
  | nexusOperationId
  | batchJobId
  | workflowRuleId
deriving BEq, DecidableEq, Repr

/-- Duration-bearing fields whose wire values are validated before Start. -/
inductive DurationField where
  | workflowExecutionTimeout
  | workflowRunTimeout
  | workflowTaskTimeout
  | workflowStartDelay
  | retryInitialInterval
  | retryMaximumInterval
  | activityScheduleToCloseTimeout
  | activityScheduleToStartTimeout
  | activityStartToCloseTimeout
  | activityHeartbeatTimeout
  | activityStartDelay
  | nexusScheduleToCloseTimeout
  | nexusScheduleToStartTimeout
  | nexusStartToCloseTimeout
deriving BEq, DecidableEq, Repr

/-- Invalid combinations or scalar values in a typed Workflow Start. -/
inductive WorkflowOptionsError where
  | invalidDuration (field : DurationField)
  | invalidRetryBackoffCoefficient (value : Float)
  | invalidRetryMaximumAttempts (value : Int32)
  | invalidRetryTimeoutFailureType (value : String)
  | retryMaximumIntervalBeforeInitial
  | workflowRunTimeoutExceedsExecutionTimeout
  | workflowTaskTimeoutExceedsRunTimeout
  | cronScheduleWithStartDelay
  | invalidPriorityKey (value : Int32)
  | invalidFairnessWeight (value : Float32)
  | fairnessKeyTooLong (bytes : Nat)
  | callbackHeaderKeyCollision (key : String)
  | invalidCompletionCallback
  | invalidSearchAttributeType (key : String)
  | unsupportedVersioningOverride
  | invalidTimeSkippingConfig
deriving Repr

/-- Invalid policy combinations specific to atomic Update-With-Start. -/
inductive UpdateWithStartOptionsError where
  | unsupportedReusePolicy (value : Int32)
  | unsupportedConflictPolicy (value : Int32)
  | onConflictOptionsRequireUseExisting
deriving Repr

inductive Error where
  | invalidField (field : Field) (value : String)
  | invalidWorkflowOptions (error : WorkflowOptionsError)
  | invalidUpdateWithStartOptions (error : UpdateWithStartOptionsError)
  | requestIdGeneration
  | invalidVisibilityPageSize (pageSize : Nat)
  | invalidVisibilityPageLimit (maximumPages : Nat)
  | visibilityPageLimitExceeded (maximumPages : Nat)
  | invalidSchedulePageSize (pageSize : Nat)
  | invalidSchedulePageLimit (maximumPages : Nat)
  | schedulePageLimitExceeded (maximumPages : Nat)
  | invalidWorkerDeploymentPageSize (pageSize : Nat)
  | invalidWorkerDeploymentPageLimit (maximumPages : Nat)
  | workerDeploymentPageLimitExceeded (maximumPages : Nat)
  | invalidActivityPageSize (pageSize : Nat)
  | invalidActivityPageLimit (maximumPages : Nat)
  | activityPageLimitExceeded (maximumPages : Nat)
  | invalidNexusOperationPageSize (pageSize : Nat)
  | invalidNexusOperationPageLimit (maximumPages : Nat)
  | nexusOperationPageLimitExceeded (maximumPages : Nat)
  | invalidNexusOperationOptions (detail : String)
  | invalidNexusOperationOutcome
  | nexusOperationFailureDecoding (error : Temporal.Failure.Error)
  | invalidBatchOperationPageSize (pageSize : Nat)
  | invalidBatchOperationPageLimit (maximumPages : Nat)
  | batchOperationPageLimitExceeded (maximumPages : Nat)
  | invalidBatchOperationOptions (detail : String)
  | invalidBatchOperationDescription
  | invalidWorkflowRulePageLimit (maximumPages : Nat)
  | workflowRulePageLimitExceeded (maximumPages : Nat)
  | invalidWorkflowRuleOptions (detail : String)
  | invalidWorkflowRuleDescription
  | invalidWorkerPageSize (pageSize : Nat)
  | invalidWorkerPageLimit (maximumPages : Nat)
  | workerPageLimitExceeded (maximumPages : Nat)
  | invalidWorkerHeartbeat (detail : String)
  | invalidWorkerDescription
  | invalidNamespacePageSize (pageSize : Nat)
  | invalidNamespacePageLimit (maximumPages : Nat)
  | namespacePageLimitExceeded (maximumPages : Nat)
  | invalidNamespaceManagementRequest (detail : String)
  | invalidTaskQueueOptions (detail : String)
  | invalidWorkerConfigOptions (detail : String)
  | invalidWorkerConfigOutcome
  | invalidActivityOptions (detail : String)
  | invalidActivityOutcome
  | activityFailureDecoding (error : Temporal.Failure.Error)
  | invalidScheduleWorkflowReusePolicy (value : Int32)
  | visibility (error : ClientError)
  | schedule (error : ClientError)
  | workerDeployment (error : ClientError)
  | activity (error : ClientError)
  | nexusOperation (error : ClientError)
  | batchOperation (error : ClientError)
  | workflowRule (error : ClientError)
  | workerVisibility (error : ClientError)
  | namespaceManagement (error : ClientError)
  | taskQueue (error : ClientError)
  | workerConfig (error : ClientError)
  | clusterMetadata (error : ClientError)
  | exactStart (error : ClientError)
  | preparedStartExternalStorageUnsupported
  | preparedStartEncoding
  | preparedStartMalformed
  | preparedStartTooLarge (maximumBytes actualBytes : Nat)
  | preparedStartNoncanonical
  | preparedStartNamespaceMismatch
  | preparedStartWorkflowTypeMismatch
  | preparedStartInputMissing
  | workflowStartReconciliationInProgress
  | workflowStartReconciliationComplete
  | signalWithStart (error : ClientError)
  | updateWithStart (error : UpdateWithStartError)
  | handle (error : Temporal.WorkflowHandle.Error)
  | payloadCodec (error : Temporal.PayloadCodec.Error)
  | externalStorageConfiguration (detail : String)
deriving Repr

structure Config where
  temporalNamespace : String
  defaultTaskQueue : String
  identity : String
  externalStorage : Option Temporal.ExternalStorage.Config := none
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

/-- Compatibility name for the shared typed Workflow contract. -/
abbrev WorkflowDefinition (Input Result : Type) :=
  Temporal.Workflow.Definition Input Result

/--
Typed options for one exact Workflow Start. Canonical Temporal messages remain
available where their contents are intentionally open-ended, so Headers,
Memo, Search Attributes, callbacks, links, versioning, priority, and time
skipping cross this facade without lossy SDK-owned copies. Omitted timeouts and
partial Retry Policies are frozen to stable wire defaults before the immutable
request is first sent; explicit duration values must be positive and within
Temporal's persistence bound. A supplied Retry Policy uses Temporal's
canonical nonnegative maximum-attempt count, where zero means unlimited
attempts.

Workflow-ID reuse is fixed to `REJECT_DUPLICATE` and conflict handling to
`FAIL`. Ordinary `startWorkflow` keeps eager execution disabled;
`startWorkflowEager` requires an explicit Worker handoff capability before it
can request and publish custody of a returned Workflow Task.
-/
structure WorkflowOptions where
  workflowId : String
  taskQueue : Option String := none
  workflowExecutionTimeout : Option Duration := none
  workflowRunTimeout : Option Duration := none
  workflowTaskTimeout : Option Duration := none
  retryPolicy : Option RetryPolicy := none
  cronSchedule : String := ""
  memo : Option Memo := none
  searchAttributes : Option SearchAttributes := none
  header : Option Header := none
  workflowStartDelay : Option Duration := none
  completionCallbacks : Array Callback := #[]
  userMetadata : Option UserMetadata := none
  links : Array Link := #[]
  versioningOverride : Option VersioningOverride := none
  priority : Option Priority := none
  timeSkippingConfig : Option TimeSkippingConfig := none

/-- Typed configuration for a namespace-scoped standalone Activity execution. -/
structure StandaloneActivityOptions where
  activityId : String
  taskQueue : Option String := none
  scheduleToCloseTimeout : Option Duration := none
  scheduleToStartTimeout : Option Duration := none
  startToCloseTimeout : Option Duration := none
  heartbeatTimeout : Option Duration := none
  retryPolicy : Option RetryPolicy := none
  searchAttributes : Option SearchAttributes := none
  header : Option Header := none
  userMetadata : Option UserMetadata := none
  priority : Option Priority := none
  completionCallbacks : Array Callback := #[]
  links : Array Link := #[]
  idReusePolicy : ActivityIdReusePolicy :=
    .ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE
  idConflictPolicy : ActivityIdConflictPolicy :=
    .ACTIVITY_ID_CONFLICT_POLICY_FAIL
  onConflictOptions : Option ActivityOnConflictOptions := none
  startDelay : Option Duration := none

/-- Exact identity of one standalone Activity run. -/
structure StandaloneActivityIdentity where
  temporalNamespace : String
  activityId : String
  runId : String
deriving BEq, Repr

/-- Terminal outcome returned by `PollActivityExecution`. -/
inductive StandaloneActivityOutcome (Output : Type) where
  | completed (result : Output)
  | failed (failure : Temporal.Failure.View) (retryState : Int32)

/-- Exact-run standalone Activity capability returned by typed Start. -/
structure StandaloneActivityHandle (Output : Type) where
  private mk ::
  identity : StandaloneActivityIdentity
  private service : Service
  private clientIdentity : String
  private requestIds : RequestIdGenerator
  private converter : Temporal.PayloadCodec.DataConverter Output

/-- Validated response evidence from one standalone Activity Start. -/
structure StandaloneActivityStart (Output : Type) where
  handle : StandaloneActivityHandle Output
  started : Bool
  link : Option Link

inductive StandaloneActivityStartResult (Output : Type) where
  | confirmed (start : StandaloneActivityStart Output)
  /-- The exact immutable request remains caller custody after ambiguity. -/
  | uncertain (request : Temporal.WorkflowClient.StartActivityExecutionRequest)

/-- Options for one standalone Activity visibility page. -/
structure ActivityListPageOptions where
  query : String := ""
  pageSize : Nat := 0
deriving BEq, Repr

/-- Bounded standalone Activity visibility collection. -/
structure ActivityListOptions extends ActivityListPageOptions where
  maximumPages : Nat := 1024
deriving BEq, Repr

/-- Typed configuration for a namespace-scoped Nexus operation execution. -/
structure StandaloneNexusOperationOptions where
  operationId : String
  endpoint : String
  scheduleToCloseTimeout : Duration
  scheduleToStartTimeout : Option Duration := none
  startToCloseTimeout : Option Duration := none
  idReusePolicy : NexusOperationIdReusePolicy :=
    .NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE
  idConflictPolicy : NexusOperationIdConflictPolicy :=
    .NEXUS_OPERATION_ID_CONFLICT_POLICY_FAIL
  searchAttributes : Option SearchAttributes := none
  nexusHeader : Std.HashMap String String := {}
  userMetadata : Option UserMetadata := none

structure StandaloneNexusOperationIdentity where
  temporalNamespace : String
  operationId : String
  runId : String
deriving BEq, Repr

inductive StandaloneNexusOperationOutcome (Output : Type) where
  | completed (result : Output)
  | failed (failure : Temporal.Failure.View)

structure StandaloneNexusOperationHandle (Output : Type) where
  private mk ::
  identity : StandaloneNexusOperationIdentity
  private service : Service
  private clientIdentity : String
  private requestIds : RequestIdGenerator
  private converter : Temporal.PayloadCodec.DataConverter Output

structure StandaloneNexusOperationStart (Output : Type) where
  handle : StandaloneNexusOperationHandle Output
  started : Bool

inductive StandaloneNexusOperationStartResult (Output : Type) where
  | confirmed (start : StandaloneNexusOperationStart Output)
  | uncertain (request : Temporal.WorkflowClient.StartNexusOperationExecutionRequest)

structure NexusOperationListPageOptions where
  query : String := ""
  pageSize : Nat := 0
deriving BEq, Repr

structure NexusOperationListOptions extends NexusOperationListPageOptions where
  maximumPages : Nat := 1024
deriving BEq, Repr

/-- A selector for exactly one Batch Operation target family. -/
inductive BatchOperationTarget where
  | visibilityQuery (query : String)
  | executions (values : Array Execution)

/-- Canonical Batch Operation variants with Client identity filled by the SDK. -/
inductive BatchOperation where
  | terminateWorkflows (options : BatchTermination := {})
  | signalWorkflows (options : BatchSignal)
  | cancelWorkflows
  | deleteWorkflows
  | resetWorkflows (options : BatchReset)
  | updateWorkflowOptions (options : BatchUpdateWorkflowOptions)
  | unpauseActivities (options : BatchUnpauseActivities)
  | resetActivities (options : BatchResetActivities)
  | updateActivityOptions (options : BatchUpdateActivityOptions)
  | cancelActivities (reason : String := "")
  | terminateActivities (reason : String := "")
  | deleteActivities

structure StartBatchOperationOptions where
  jobId : String
  reason : String
  target : BatchOperationTarget
  operation : BatchOperation
  maxOperationsPerSecond : Float32 := 0.0

structure BatchOperationHandle where
  private mk ::
  temporalNamespace : String
  jobId : String
  private service : Service
  private clientIdentity : String

structure BatchOperationListPageOptions where
  pageSize : Nat := 0
deriving BEq, Repr

structure BatchOperationListOptions extends BatchOperationListPageOptions where
  maximumPages : Nat := 1024
deriving BEq, Repr

structure CreateWorkflowRuleOptions where
  spec : WorkflowRuleSpec
  description : String := ""
  forceScan : Bool := false

structure WorkflowRuleHandle where
  private mk ::
  temporalNamespace : String
  ruleId : String
  private service : Service
  private clientIdentity : String

structure CreatedWorkflowRule where
  handle : WorkflowRuleHandle
  rule : WorkflowRule
  /-- Batch job created by canonical force-scan, if requested. -/
  batchJobId : Option String

structure WorkflowRuleListOptions where
  maximumPages : Nat := 1024
deriving BEq, Repr

structure WorkerListPageOptions where
  query : String := ""
  pageSize : Nat := 0
  includeSystemWorkers : Bool := false
deriving BEq, Repr

structure WorkerListOptions extends WorkerListPageOptions where
  maximumPages : Nat := 1024
deriving BEq, Repr

structure NamespaceListPageOptions where
  pageSize : Nat := 0
  namespaceFilter : Option NamespaceFilter := none

structure NamespaceListOptions extends NamespaceListPageOptions where
  maximumPages : Nat := 1024

/-- Canonical mutable fields of a running standalone Activity. -/
inductive ActivityExecutionOptionsField where
  | taskQueue
  | scheduleToCloseTimeout
  | scheduleToStartTimeout
  | startToCloseTimeout
  | heartbeatTimeout
  | retryPolicy
  | priority
  | startDelay
deriving BEq, DecidableEq, Repr

namespace ActivityExecutionOptionsField

def wirePath : ActivityExecutionOptionsField → String
  | .taskQueue => "task_queue"
  | .scheduleToCloseTimeout => "schedule_to_close_timeout"
  | .scheduleToStartTimeout => "schedule_to_start_timeout"
  | .startToCloseTimeout => "start_to_close_timeout"
  | .heartbeatTimeout => "heartbeat_timeout"
  | .retryPolicy => "retry_policy"
  | .priority => "priority"
  | .startDelay => "start_delay"

end ActivityExecutionOptionsField

/-- An explicit partial update or restoration of the Activity's start options. -/
inductive ActivityExecutionOptionsUpdate where
  | set (options : ActivityExecutionOptions)
      (fields : Array ActivityExecutionOptionsField)
  | restoreOriginal

structure StandaloneActivityUnpauseOptions where
  reason : String := ""
  jitter : Option Duration := none

structure StandaloneActivityResetOptions where
  keepPaused : Bool := false
  jitter : Option Duration := none
  restoreOriginalOptions : Bool := false
  resetHeartbeat : Bool := false

/--
Typed options for an atomic Signal-With-Start. The canonical RPC supports the
same persisted start configuration except completion callbacks and eager
execution, so unsupported Start-only fields are absent from this type.

The operation fixes closed-ID reuse to `ALLOW_DUPLICATE` and running-ID
conflicts to `USE_EXISTING`: an existing execution is signaled, while a closed
chain permits a new execution to be started and signaled atomically.
-/
structure SignalWithStartOptions where
  workflowId : String
  taskQueue : Option String := none
  workflowExecutionTimeout : Option Duration := none
  workflowRunTimeout : Option Duration := none
  workflowTaskTimeout : Option Duration := none
  retryPolicy : Option RetryPolicy := none
  cronSchedule : String := ""
  memo : Option Memo := none
  searchAttributes : Option SearchAttributes := none
  header : Option Header := none
  workflowStartDelay : Option Duration := none
  userMetadata : Option UserMetadata := none
  links : Array Link := #[]
  versioningOverride : Option VersioningOverride := none
  priority : Option Priority := none
  timeSkippingConfig : Option TimeSkippingConfig := none

/--
Typed Start configuration for one atomic Update-With-Start operation.
Temporal requires an explicit running-execution conflict policy for this API;
only the three current policies and the three nondeprecated closed-ID reuse
policies are accepted. Cron, delayed, and eager Starts are absent because the
canonical compound RPC forbids them.
-/
structure UpdateWithStartOptions where
  workflowId : String
  workflowIdConflictPolicy : WorkflowIdConflictPolicy
  workflowIdReusePolicy : WorkflowIdReusePolicy :=
    Temporal.Proto.workflowIdReuseAllowDuplicate
  taskQueue : Option String := none
  workflowExecutionTimeout : Option Duration := none
  workflowRunTimeout : Option Duration := none
  workflowTaskTimeout : Option Duration := none
  retryPolicy : Option RetryPolicy := none
  memo : Option Memo := none
  searchAttributes : Option SearchAttributes := none
  header : Option Header := none
  completionCallbacks : Array Callback := #[]
  userMetadata : Option UserMetadata := none
  links : Array Link := #[]
  versioningOverride : Option VersioningOverride := none
  onConflictOptions : Option OnConflictOptions := none
  priority : Option Priority := none
  timeSkippingConfig : Option TimeSkippingConfig := none

private def SignalWithStartOptions.workflowOptions
    (options : SignalWithStartOptions) : WorkflowOptions := {
  workflowId := options.workflowId
  taskQueue := options.taskQueue
  workflowExecutionTimeout := options.workflowExecutionTimeout
  workflowRunTimeout := options.workflowRunTimeout
  workflowTaskTimeout := options.workflowTaskTimeout
  retryPolicy := options.retryPolicy
  cronSchedule := options.cronSchedule
  memo := options.memo
  searchAttributes := options.searchAttributes
  header := options.header
  workflowStartDelay := options.workflowStartDelay
  userMetadata := options.userMetadata
  links := options.links
  versioningOverride := options.versioningOverride
  priority := options.priority
  timeSkippingConfig := options.timeSkippingConfig
}

private def UpdateWithStartOptions.workflowOptions
    (options : UpdateWithStartOptions) : WorkflowOptions := {
  workflowId := options.workflowId
  taskQueue := options.taskQueue
  workflowExecutionTimeout := options.workflowExecutionTimeout
  workflowRunTimeout := options.workflowRunTimeout
  workflowTaskTimeout := options.workflowTaskTimeout
  retryPolicy := options.retryPolicy
  memo := options.memo
  searchAttributes := options.searchAttributes
  header := options.header
  completionCallbacks := options.completionCallbacks
  userMetadata := options.userMetadata
  links := options.links
  versioningOverride := options.versioningOverride
  priority := options.priority
  timeSkippingConfig := options.timeSkippingConfig
}

private def retainedStartMapPayload
    (payload : _root_.temporal.api.common.v1.Payload) : Bool :=
  !payload.data.isEmpty && payload.data != "[]".toUTF8

namespace WorkflowOptions

private def maximumDurationSeconds : Int64 :=
  315_576_000_000

private def canonicalDuration (duration : Duration) : Bool :=
  duration.seconds >= 0 && duration.seconds <= maximumDurationSeconds &&
    duration.nanos >= 0 && duration.nanos < 1_000_000_000

private def positiveDuration (duration : Duration) : Bool :=
  canonicalDuration duration &&
    (duration.seconds > 0 || duration.nanos > 0)

private def durationLessThan (left right : Duration) : Bool :=
  left.seconds < right.seconds ||
    (left.seconds == right.seconds && left.nanos < right.nanos)

private def validWorkflowTaskTimeout (duration : Duration) : Bool :=
  duration.seconds < 120 ||
    (duration.seconds == 120 && duration.nanos == 0)

private def validateDuration
    (field : DurationField) (duration : Option Duration) :
    Except Error Unit := do
  if let some duration := duration then
    unless positiveDuration duration do
      throw (.invalidWorkflowOptions (.invalidDuration field))

private def validTimeoutFailureType (value : String) : Bool :=
  value == "TemporalTimeout:StartToClose" ||
    value == "TemporalTimeout:ScheduleToStart" ||
    value == "TemporalTimeout:ScheduleToClose" ||
    value == "TemporalTimeout:Heartbeat" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_SCHEDULE_TO_START" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_SCHEDULE_TO_CLOSE" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_HEARTBEAT"

private def validateRetryPolicy
    (retryPolicy : Option RetryPolicy) : Except Error Unit := do
  let some retryPolicy := retryPolicy | return
  validateDuration .retryInitialInterval retryPolicy.initial_interval
  validateDuration .retryMaximumInterval retryPolicy.maximum_interval
  let coefficient := retryPolicy.backoff_coefficient
  unless coefficient == 0.0 ||
      (coefficient.isFinite && coefficient >= 1.0) do
    throw (.invalidWorkflowOptions
      (.invalidRetryBackoffCoefficient coefficient))
  unless retryPolicy.maximum_attempts >= 0 do
    throw (.invalidWorkflowOptions
      (.invalidRetryMaximumAttempts retryPolicy.maximum_attempts))
  if let some maximum := retryPolicy.maximum_interval then
    let initial := retryPolicy.initial_interval.getD { seconds := 1 }
    if durationLessThan maximum initial then
      throw (.invalidWorkflowOptions .retryMaximumIntervalBeforeInitial)
  for failureType in retryPolicy.non_retryable_error_types do
    if failureType.startsWith "TemporalTimeout:" &&
        !validTimeoutFailureType failureType then
      throw (.invalidWorkflowOptions
        (.invalidRetryTimeoutFailureType failureType))

private def validatePriority
    (priority : Option Priority) : Except Error Unit := do
  let some priority := priority | return
  unless priority.priority_key >= 0 do
    throw (.invalidWorkflowOptions
      (.invalidPriorityKey priority.priority_key))
  let fairnessKeyBytes := priority.fairness_key.toUTF8.size
  if fairnessKeyBytes > 64 then
    throw (.invalidWorkflowOptions (.fairnessKeyTooLong fairnessKeyBytes))
  if !priority.fairness_weight.isFinite ||
      priority.fairness_weight < 0.0 then
    throw (.invalidWorkflowOptions
      (.invalidFairnessWeight priority.fairness_weight))

private def validateCallbacks
    (callbacks : Array Callback) : Except Error Unit := do
  for callback in callbacks do
    let some (.nexus nexus) := callback.variant
      | throw (.invalidWorkflowOptions .invalidCompletionCallback)
    let normalizedKeys := nexus.header.toList.map fun (key, _) => key.toLower
    for key in normalizedKeys do
      if (normalizedKeys.filter (· == key)).length > 1 then
        throw (.invalidWorkflowOptions (.callbackHeaderKeyCollision key))

private def canonicalSearchAttributeType (value : ByteArray) : Bool :=
  #["Text", "Keyword", "Int", "Double", "Bool", "Datetime", "KeywordList"]
    |>.any fun candidate => candidate.toUTF8 == value

private def validateSearchAttributes
    (attributes : Option SearchAttributes) : Except Error Unit := do
  let some attributes := attributes | return
  for (key, payload) in attributes.indexed_fields.toList do
    if retainedStartMapPayload payload then
      let some attributeType := payload.metadata.get? "type"
        | throw (.invalidWorkflowOptions (.invalidSearchAttributeType key))
      unless canonicalSearchAttributeType attributeType do
        throw (.invalidWorkflowOptions (.invalidSearchAttributeType key))

private def validateVersioningOverride
    (versioning : Option VersioningOverride) : Except Error Unit := do
  let some versioning := versioning | return
  let currentOnly : VersioningOverride := { override := versioning.override }
  let usesOnlyCurrentFields := match
      _root_.temporal.api.workflow.v1.VersioningOverride.encodeWithOptions
        Protobuf.Encoding.EncodeOptions.withDeterministic versioning,
      _root_.temporal.api.workflow.v1.VersioningOverride.encodeWithOptions
        Protobuf.Encoding.EncodeOptions.withDeterministic currentOnly with
    | .ok versioning, .ok currentOnly => versioning == currentOnly
    | _, _ => false
  unless usesOnlyCurrentFields do
    throw (.invalidWorkflowOptions .unsupportedVersioningOverride)
  match versioning.override with
  | some (.pinned pinned) =>
      unless pinned.behavior.isKnown && pinned.version.any (fun version =>
          Temporal.Identifiers.isSafeNonBlank version.deployment_name &&
          Temporal.Identifiers.isSafeNonBlank version.build_id) do
        throw (.invalidWorkflowOptions .unsupportedVersioningOverride)
  | some (.auto_upgrade enabled) =>
      unless enabled do
        throw (.invalidWorkflowOptions .unsupportedVersioningOverride)
  | some (.one_time oneTime) =>
      unless oneTime.target_deployment_version.any (fun version =>
          Temporal.Identifiers.isSafeNonBlank version.deployment_name &&
          Temporal.Identifiers.isSafeNonBlank version.build_id) do
        throw (.invalidWorkflowOptions .unsupportedVersioningOverride)
  | _ => throw (.invalidWorkflowOptions .unsupportedVersioningOverride)

private def validateTimeSkippingConfig
    (config : Option TimeSkippingConfig) : Except Error Unit := do
  let some config := config | return
  unless config.max_session_skip_count >= 0 do
    throw (.invalidWorkflowOptions .invalidTimeSkippingConfig)
  if let some fastForward := config.fast_forward_config then
    unless config.enabled &&
        Temporal.Identifiers.isSafeNonBlank fastForward.id &&
        fastForward.duration.any positiveDuration do
      throw (.invalidWorkflowOptions .invalidTimeSkippingConfig)

def validate (options : WorkflowOptions) : Except Error Unit := do
  validateDuration .workflowExecutionTimeout options.workflowExecutionTimeout
  validateDuration .workflowRunTimeout options.workflowRunTimeout
  validateDuration .workflowTaskTimeout options.workflowTaskTimeout
  if let some task := options.workflowTaskTimeout then
    unless validWorkflowTaskTimeout task do
      throw (.invalidWorkflowOptions
        (.invalidDuration .workflowTaskTimeout))
  validateDuration .workflowStartDelay options.workflowStartDelay
  validateRetryPolicy options.retryPolicy
  validatePriority options.priority
  validateCallbacks options.completionCallbacks
  validateSearchAttributes options.searchAttributes
  validateVersioningOverride options.versioningOverride
  validateTimeSkippingConfig options.timeSkippingConfig
  match options.workflowExecutionTimeout, options.workflowRunTimeout with
  | some execution, some run =>
      if durationLessThan execution run then
        throw (.invalidWorkflowOptions
          .workflowRunTimeoutExceedsExecutionTimeout)
  | _, _ => pure ()
  let effectiveRunTimeout :=
    options.workflowRunTimeout.orElse fun _ =>
      options.workflowExecutionTimeout
  match effectiveRunTimeout, options.workflowTaskTimeout with
  | some run, some task =>
      if durationLessThan run task then
        throw (.invalidWorkflowOptions
          .workflowTaskTimeoutExceedsRunTimeout)
  | _, _ => pure ()
  if !options.cronSchedule.isEmpty && options.workflowStartDelay.isSome then
    throw (.invalidWorkflowOptions .cronScheduleWithStartDelay)

end WorkflowOptions

private def activityOptionValidation
    (detail : String) (validation : Except Error Unit) : Except Error Unit :=
  match validation with
  | .ok () => pure ()
  | .error _ => throw (.invalidActivityOptions detail)

namespace StandaloneActivityOptions

def validate (options : StandaloneActivityOptions) : Except Error Unit := do
  let durations := #[
    (DurationField.activityScheduleToCloseTimeout,
      options.scheduleToCloseTimeout),
    (.activityScheduleToStartTimeout, options.scheduleToStartTimeout),
    (.activityStartToCloseTimeout, options.startToCloseTimeout),
    (.activityHeartbeatTimeout, options.heartbeatTimeout),
    (.activityStartDelay, options.startDelay)
  ]
  for (field, duration) in durations do
    activityOptionValidation s!"invalid Activity duration: {repr field}" <|
      WorkflowOptions.validateDuration field duration
  if options.scheduleToCloseTimeout.isNone &&
      options.startToCloseTimeout.isNone then
    throw (.invalidActivityOptions
      "schedule-to-close or start-to-close timeout is required")
  activityOptionValidation "invalid Activity retry policy" <|
    WorkflowOptions.validateRetryPolicy options.retryPolicy
  activityOptionValidation "invalid Activity priority" <|
    WorkflowOptions.validatePriority options.priority
  activityOptionValidation "invalid Activity completion callback" <|
    WorkflowOptions.validateCallbacks options.completionCallbacks
  activityOptionValidation "invalid Activity search attributes" <|
    WorkflowOptions.validateSearchAttributes options.searchAttributes
  let reuse := options.idReusePolicy
  unless reuse == .ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE ||
      reuse == .ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY ||
      reuse == .ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE do
    throw (.invalidActivityOptions "unsupported Activity ID reuse policy")
  let conflict := options.idConflictPolicy
  unless conflict == .ACTIVITY_ID_CONFLICT_POLICY_FAIL ||
      conflict == .ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING do
    throw (.invalidActivityOptions "unsupported Activity ID conflict policy")
  if options.onConflictOptions.isSome &&
      conflict != .ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING then
    throw (.invalidActivityOptions
      "on-conflict options require USE_EXISTING")

end StandaloneActivityOptions

namespace UpdateWithStartOptions

private def validReusePolicy (policy : WorkflowIdReusePolicy) : Bool :=
  policy == Temporal.Proto.workflowIdReuseAllowDuplicate ||
    policy == Temporal.Proto.workflowIdReuseAllowDuplicateFailedOnly ||
    policy == Temporal.Proto.workflowIdReuseRejectDuplicate

private def validConflictPolicy (policy : WorkflowIdConflictPolicy) : Bool :=
  policy == Temporal.Proto.workflowIdConflictFail ||
    policy == Temporal.Proto.workflowIdConflictUseExisting ||
    policy == Temporal.Proto.workflowIdConflictTerminateExisting

private def validatePolicies
    (options : UpdateWithStartOptions) : Except Error Unit := do
  unless validReusePolicy options.workflowIdReusePolicy do
    throw (.invalidUpdateWithStartOptions
      (.unsupportedReusePolicy options.workflowIdReusePolicy.toInt32))
  unless validConflictPolicy options.workflowIdConflictPolicy do
    throw (.invalidUpdateWithStartOptions
      (.unsupportedConflictPolicy options.workflowIdConflictPolicy.toInt32))
  if options.onConflictOptions.isSome &&
      options.workflowIdConflictPolicy !=
        Temporal.Proto.workflowIdConflictUseExisting then
    throw (.invalidUpdateWithStartOptions
      .onConflictOptionsRequireUseExisting)

end UpdateWithStartOptions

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

private inductive WorkflowStartReplayState where
  | available
  | replaying
  | terminal

/--
Opaque in-memory custody for one high-level Workflow Start whose server outcome
remains ambiguous. Its private replay action closes over the exact validated
request, originating service owner, and result converter, so callers cannot
substitute a record-updated generated request or reinterpret a confirmation
with another Workflow definition. The originating connection must remain open.
-/
structure WorkflowStartUncertainty (Result : Type) where
  private mk ::
  private request : StartRequest
  private replayStart : IO Temporal.ExactStart.ReplayFence
  private replayState : IO.Ref WorkflowStartReplayState
  private service : Service
  private temporalNamespace : String
  private clientIdentity : String
  private resultConverter : Temporal.PayloadCodec.DataConverter Result

namespace WorkflowStartUncertainty

/-- Terminal observation from one admitted reconciliation replay. -/
inductive ReconciliationResult (Result : Type) where
  | confirmed (handle : Temporal.WorkflowHandle.Handle Result)
  /--
  Exact replay observed `ALREADY_EXISTS`, but no execution was recoverable by
  the immediately following Describe. This does not prove that the original
  Start never committed and does not authorize starting the Workflow again.
  -/
  | notRecoverableNow

/-- Workflow ID retained for diagnostics and operational correlation. -/
def workflowId (evidence : WorkflowStartUncertainty Result) : String :=
  evidence.request.workflow_id

/-- Stable Start request ID retained for diagnostics and correlation. -/
def requestId (evidence : WorkflowStartUncertainty Result) : String :=
  evidence.request.request_id

/--
Replay the privately retained request and reconcile it to a terminal
observation. A confirmed or `notRecoverableNow` result consumes this capability;
an unresolved error rearms it for prompt retry. Concurrent replay is rejected.

Replay is deliberately uncancelled because cancellation cannot prove whether
the original Start committed. It is an in-memory, origin-connection recovery
mechanism, not durable crash-recovery custody. The caller must reconcile before
the execution can close and be deleted: a request ID is not a durable fence
across deletion and Workflow-ID reuse.
-/
def replay
    (evidence : WorkflowStartUncertainty Result) :
    IO (Except Error (ReconciliationResult Result)) := do
  let prior ← evidence.replayState.modifyGet fun state =>
    match state with
    | .available => (state, .replaying)
    | .replaying | .terminal => (state, state)
  match prior with
  | .replaying => return .error .workflowStartReconciliationInProgress
  | .terminal => return .error .workflowStartReconciliationComplete
  | .available => pure ()
  let replayed : Except IO.Error Temporal.ExactStart.ReplayFence ← try
    pure (Except.ok (← evidence.replayStart))
  catch error =>
    pure (Except.error error)
  match replayed with
  | .error _ =>
      evidence.replayState.set .available
      pure (.error (.exactStart (.transport .actionFailed)))
  | .ok .absent =>
      evidence.replayState.set .terminal
      pure (.ok .notRecoverableNow)
  | .ok (.unresolved error) =>
      evidence.replayState.set .available
      pure (.error (.exactStart error))
  | .ok (.confirmed chain) =>
      evidence.replayState.set .terminal
      let identity ← match Temporal.WorkflowHandle.Identity.ofExecution
          evidence.temporalNamespace chain.current with
        | .ok identity => pure identity
        | .error error => return .error (.handle error)
      match Temporal.WorkflowHandle.Handle.ofServiceForChainWithConverter
          evidence.service identity chain.firstRunId evidence.resultConverter
          evidence.clientIdentity with
      | .ok handle => pure (.ok (.confirmed handle))
      | .error error => pure (.error (.handle error))

end WorkflowStartUncertainty

inductive StartResult (Result : Type) where
  | confirmed (handle : Temporal.WorkflowHandle.Handle Result)
  /-- Opaque replay custody for the exact validated Start. -/
  | uncertain (evidence : WorkflowStartUncertainty Result)

/--
An immutable, typed, network-free Workflow Start prepared for persistence.
The raw request and converters remain private so callers can persist or replay
the exact canonical bytes but cannot record-update the ownership evidence.
-/
structure PreparedWorkflowStart (Input Result : Type) where
  private mk ::
  private request : StartRequest
  private originalInput : Input
  private workflow : WorkflowDefinition Input Result

namespace PreparedWorkflowStart

def input (prepared : PreparedWorkflowStart Input Result) : Input :=
  prepared.originalInput

def workflowId (prepared : PreparedWorkflowStart Input Result) : String :=
  prepared.request.workflow_id

def requestId (prepared : PreparedWorkflowStart Input Result) : String :=
  prepared.request.request_id

/-- Deterministic protobuf bytes suitable for durable custody. -/
def encode (prepared : PreparedWorkflowStart Input Result) : Except Error ByteArray :=
  Temporal.WorkflowClient.encodeStartRequest prepared.request
    |>.mapError fun _ => .preparedStartEncoding

end PreparedWorkflowStart

/-- Initial submission of a prepared request either confirms a handle or leaves
the caller's prepared value as the exact replay capability. -/
inductive PreparedStartResult (Result : Type) where
  | confirmed (handle : Temporal.WorkflowHandle.Handle Result)
  | uncertain

/-- One durable replay observation for a prepared request. -/
inductive PreparedReplayResult (Result : Type) where
  | confirmed (handle : Temporal.WorkflowHandle.Handle Result)
  | notRecoverableNow

abbrev EagerWorkflowTask :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse

/--
Two-stage custody transfer for a Workflow Task returned by eager Start.
`accept` owns the token on success. On rejection or exception the Client calls
`contain`; `contain` must terminally settle or enqueue the exact token before
returning success. This makes every callback outcome explicit ownership rather
than a best-effort notification.
-/
structure EagerWorkflowTaskHandoff where
  temporalNamespace : String
  taskQueue : String
  accept : EagerWorkflowTask → IO (Except String Unit)
  contain : EagerWorkflowTask → String → IO (Except String Unit)

structure EagerStartConfirmation (Result : Type) where
  handle : Temporal.WorkflowHandle.Handle Result
  taskTransferred : Bool
  link : Option Link

inductive EagerStartResult (Result : Type) where
  | confirmed (confirmation : EagerStartConfirmation Result)
  /-- The immutable eager request remains caller custody after ambiguity. -/
  | uncertain (request : StartRequest)

/-- A successful atomic signal together with an exact-run typed handle. -/
structure SignalWithStartConfirmation (Result : Type) where
  handle : Temporal.WorkflowHandle.Handle Result
  disposition : Temporal.WorkflowClient.StartDisposition
  /-- Preserved exactly; older servers and existing-run responses may omit it. -/
  firstExecutionRunId : String
  signalLink : Option Link

inductive SignalWithStartResult (Result : Type) where
  | confirmed (confirmation : SignalWithStartConfirmation Result)
  /--
  The frozen canonical request is retained for reconciliation. It is not a
  lifecycle-wide safe replay capability after execution closure or ID reuse.
  -/
  | uncertain (request : SignalWithStartRequest)

/-- Durable lifecycle stage accepted by the compound operation. -/
inductive UpdateWithStartWaitStage where
  | accepted
  | completed
deriving BEq, DecidableEq, Repr

namespace UpdateWithStartWaitStage

private def toWire : UpdateWithStartWaitStage →
    _root_.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
  | .accepted => Temporal.Proto.updateLifecycleStageAccepted
  | .completed => Temporal.Proto.updateLifecycleStageCompleted

end UpdateWithStartWaitStage

/-- Typed exact-run capabilities proven by one compound service response. -/
structure UpdateWithStartConfirmation (WorkflowResult UpdateResult : Type) where
  workflowHandle : Temporal.WorkflowHandle.Handle WorkflowResult
  update : Temporal.WorkflowHandle.StartedUpdate UpdateResult
  disposition : Temporal.WorkflowClient.StartDisposition
  status : Int32
  firstExecutionRunId : String
  startLink : Option Link := none
  updateLink : Option Link := none

/--
An OK compound response whose exact capabilities could not be fully refined or
whose terminal Update outcome could not be decoded. The canonical response is
retained together with every capability that was safely constructed, so a
definite commit never collapses into an owner-free language error.
-/
structure UpdateWithStartCommittedUnrefined
    (WorkflowResult UpdateResult : Type) where
  request : UpdateWithStartRequest
  outcome : Temporal.WorkflowClient.UpdateWithStartOutcome
  workflowHandle : Option (Temporal.WorkflowHandle.Handle WorkflowResult) := none
  updateHandle : Option (Temporal.WorkflowHandle.UpdateHandle UpdateResult) := none
  error : Temporal.WorkflowHandle.Error

/--
Exact handles plus frozen recovery evidence from a valid response which has
not yet reached the caller's requested durable Update stage.
-/
structure UpdateWithStartPending (WorkflowResult UpdateResult : Type) where
  request : UpdateWithStartRequest
  outcome : Temporal.WorkflowClient.UpdateWithStartOutcome
  confirmation : UpdateWithStartConfirmation WorkflowResult UpdateResult

/-- Evidence retained when the single compound RPC may have committed. -/
structure UpdateWithStartUncertainty where
  request : UpdateWithStartRequest
  error : UpdateWithStartError

inductive UpdateWithStartResult (WorkflowResult UpdateResult : Type) where
  | confirmed
      (confirmation :
        UpdateWithStartConfirmation WorkflowResult UpdateResult)
  /--
  The server returned an exact correlated response before the requested
  accepted/completed wait stage. Poll the retained exact Update handle; do not
  replay the compound request across a possible Workflow lifecycle boundary.
  -/
  | pending
      (evidence : UpdateWithStartPending WorkflowResult UpdateResult)
  | committedUnrefined
      (evidence :
        UpdateWithStartCommittedUnrefined WorkflowResult UpdateResult)
  /--
  The byte-stable canonical request remains caller-owned evidence. It is not a
  generally safe delayed replay capability after Workflow closure or ID reuse.
  -/
  | uncertain (evidence : UpdateWithStartUncertainty)

inductive ExecuteResult (Result : Type) where
  | finished (outcome : Temporal.WorkflowHandle.Outcome Result)
  /-- Result polling never starts when Start ownership remains uncertain. -/
  | uncertainStart (evidence : WorkflowStartUncertainty Result)

/-- Canonical values required to create one durable Schedule. -/
structure ScheduleCreateOptions where
  scheduleId : String
  schedule : Schedule
  initialPatch : Option SchedulePatch := none
  memo : Option Memo := none
  searchAttributes : Option SearchAttributes := none

/-- Typed Workflow start values accepted by a Temporal Schedule action. -/
structure ScheduleWorkflowOptions where
  workflowId : String
  taskQueue : Option String := none
  workflowExecutionTimeout : Option Duration := none
  workflowRunTimeout : Option Duration := none
  workflowTaskTimeout : Option Duration := none
  workflowIdReusePolicy : WorkflowIdReusePolicy :=
    Temporal.Proto.workflowIdReuseAllowDuplicate
  retryPolicy : Option RetryPolicy := none
  memo : Option Memo := none
  searchAttributes : Option SearchAttributes := none
  header : Option Header := none
  userMetadata : Option UserMetadata := none
  versioningOverride : Option VersioningOverride := none
  priority : Option Priority := none

/-- Values replaced atomically by one conflict-token-fenced Schedule update. -/
structure ScheduleUpdateOptions where
  schedule : Schedule
  conflictToken : ByteArray
  memo : Option Memo := none
  searchAttributes : Option SearchAttributes := none

structure ScheduleListPageOptions where
  query : String := ""
  pageSize : Nat := 100
deriving BEq, Repr

structure ScheduleListOptions extends ScheduleListPageOptions where
  maximumPages : Nat := 100
deriving BEq, Repr

structure WorkerDeploymentListOptions where
  pageSize : Nat := 100
  maximumPages : Nat := 100
deriving BEq, Repr

abbrev WorkerDeploymentSummary :=
  _root_.temporal.api.workflowservice.v1.ListWorkerDeploymentsResponse.WorkerDeploymentSummary

/-- Stable Schedule identity and the capabilities needed for later mutations. -/
structure ScheduleHandle where
  private mk ::
  temporalNamespace : String
  scheduleId : String
  identity : String
  private service : Service
  private requestIds : RequestIdGenerator

/-- A created Schedule handle plus the server's initial optimistic-lock token. -/
structure CreatedSchedule where
  handle : ScheduleHandle
  conflictToken : ByteArray

namespace ScheduleHandle

private def nextRequestId (handle : ScheduleHandle) : IO (Except Error String) := do
  let requestId ← handle.requestIds.next
  if Temporal.Identifiers.isSafeNonBlank requestId then pure (.ok requestId)
  else pure (.error .requestIdGeneration)

def describe
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation) :
    IO (Except Error ScheduleDescription) := do
  match ← handle.service.describeSchedule cancellation {
      «namespace» := handle.temporalNamespace
      schedule_id := handle.scheduleId
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.schedule error))

/-- Ask Temporal to calculate matching action times in `[startTime, endTime)`. -/
def matchingTimes
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation)
    (startTime endTime : Timestamp) : IO (Except Error (Array Timestamp)) := do
  match ← handle.service.listScheduleMatchingTimes cancellation {
      «namespace» := handle.temporalNamespace
      schedule_id := handle.scheduleId
      start_time := some startTime
      end_time := some endTime
    } with
  | .ok response => pure (.ok response.start_time)
  | .error error => pure (.error (.schedule error))

def update
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation)
    (options : ScheduleUpdateOptions) : IO (Except Error Unit) := do
  let requestId ← match ← handle.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  match ← handle.service.updateSchedule cancellation {
      «namespace» := handle.temporalNamespace
      schedule_id := handle.scheduleId
      schedule := some options.schedule
      conflict_token := options.conflictToken
      identity := handle.identity
      request_id := requestId
      search_attributes := options.searchAttributes
      memo := options.memo
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.schedule error))

def patch
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation)
    (patch : SchedulePatch) : IO (Except Error Unit) := do
  let requestId ← match ← handle.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  match ← handle.service.patchSchedule cancellation {
      «namespace» := handle.temporalNamespace
      schedule_id := handle.scheduleId
      patch := some patch
      identity := handle.identity
      request_id := requestId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.schedule error))

def pause
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation)
    (note : String) : IO (Except Error Unit) :=
  handle.patch cancellation { pause := note }

def unpause
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation)
    (note : String) : IO (Except Error Unit) :=
  handle.patch cancellation { unpause := note }

def trigger
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation)
    (request : _root_.temporal.api.schedule.v1.TriggerImmediatelyRequest := {}) :
    IO (Except Error Unit) :=
  handle.patch cancellation { trigger_immediately := some request }

def backfill
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation)
    (requests : Array _root_.temporal.api.schedule.v1.BackfillRequest) :
    IO (Except Error Unit) :=
  handle.patch cancellation { backfill_request := requests }

def delete
    (handle : ScheduleHandle) (cancellation : Grpc.Cancellation) :
    IO (Except Error Unit) := do
  match ← handle.service.deleteSchedule cancellation {
      «namespace» := handle.temporalNamespace
      schedule_id := handle.scheduleId
      identity := handle.identity
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.schedule error))

end ScheduleHandle

structure Client where
  private mk ::
  config : Config
  private service : Service
  private pinnedNamespaceIdentity : Option String
  private startOwner :
    StartRequest →
      IO (Except ClientError Temporal.ExactStart.StartOwnership)
  private eagerStartOwner :
    Temporal.ExactStart.InitialCall → (Service → Service) → StartRequest →
      IO (Except ClientError Temporal.ExactStart.StartOwnership)
  private replayStart :
    StartRequest → IO Temporal.ExactStart.ReplayFence
  private requestIds : RequestIdGenerator

private def trustedScope
    (service : Service) (temporalNamespace : String) :
    Temporal.WorkflowClient.ServiceScope := {
  temporalNamespace
  run := fun action => action service
}

private def productionScope
    (client : WireClient)
    (temporalNamespace expectedNamespaceIdentity : String)
    (interceptors : Array Temporal.ClientInterceptor.Interceptor) :
    Temporal.WorkflowClient.ServiceScope := {
  temporalNamespace
  run := fun action => do
    match ← client.withServiceGeneration fun rawService => do
      let service := Temporal.ClientInterceptor.intercept rawService interceptors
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

private def eagerStartWithScope
    (scope : Temporal.WorkflowClient.ServiceScope)
    (effects : Temporal.ExactStart.Effects)
    (initialCall : Temporal.ExactStart.InitialCall)
    (decorate : Service → Service)
    (request : StartRequest) : IO (Except ClientError Temporal.ExactStart.StartOwnership) :=
  Temporal.ExactStart.startWithOwnershipMode .eagerTransferred {
    temporalNamespace := scope.temporalNamespace
    run := fun action => scope.run fun service => action (decorate service)
  } effects initialCall request

private def runScopedUpdate
    (scope : Temporal.WorkflowClient.ServiceScope)
    (action : Service →
      IO (Except Temporal.WorkflowClient.UpdateError Result)) :
    IO (Except Temporal.WorkflowClient.UpdateError Result) := do
  match ← scope.run fun service => do pure (.ok (← action service)) with
  | .error error => pure (.error (.client error))
  | .ok result => pure result

/--
Project the handle-facing WorkflowService surface through the namespace-pinned
scope. Update calls retain their richer error channels by carrying the inner
result through the ordinary Client-error scope.
-/
private def scopedHandleService
    (scope : Temporal.WorkflowClient.ServiceScope)
    (fallback : Service) : Service :=
  {
    fallback with
    signal := fun request => scope.run fun service => service.signal request
    query := fun cancellation request =>
      scope.run fun service => service.query cancellation request
    requestCancel := fun request =>
      scope.run fun service => service.requestCancel request
    terminate := fun request => scope.run fun service => service.terminate request
    reset := fun request => scope.run fun service => service.reset request
    delete := fun request => scope.run fun service => service.delete request
    pause := fun request => scope.run fun service => service.pause request
    unpause := fun request => scope.run fun service => service.unpause request
    updateOptions := fun request =>
      scope.run fun service => service.updateOptions request
    pollWorkflowExecutionTimeSkipping := fun cancellation request =>
      scope.run fun service =>
        service.pollWorkflowExecutionTimeSkipping cancellation request
    describeDetailed := fun request =>
      scope.run fun service => service.describeDetailed request
    getHistoryPage := fun cancellation request =>
      scope.run fun service => service.getHistoryPage cancellation request
    getReverseHistoryPage := fun cancellation request =>
      scope.run fun service => service.getReverseHistoryPage cancellation request
    getClosePage := fun cancellation request =>
      scope.run fun service => service.getClosePage cancellation request
    updateWorkflowExecution := fun cancellation request =>
      runScopedUpdate scope fun service =>
        service.updateWorkflowExecution cancellation request
    pollWorkflowExecutionUpdate := fun cancellation request =>
      runScopedUpdate scope fun service =>
        service.pollWorkflowExecutionUpdate cancellation request
  }

namespace Client

/--
Create a Client-side handle for out-of-band settlement of one exact
Workflow-scheduled Activity.
-/
def asyncActivityHandle
    (client : Client) (workflowId runId activityId : String) :
    Except Temporal.AsyncActivityHandle.Error
      Temporal.AsyncActivityHandle.Handle := do
  let identity ← Temporal.AsyncActivityHandle.Identity.create
    client.config.temporalNamespace workflowId runId activityId
  Temporal.AsyncActivityHandle.Handle.ofService
    client.service identity client.config.identity

/--
Create a Client-side asynchronous Activity handle from the opaque task token
received by an Activity Worker. `resourceId` is an optional server routing hint.
-/
def asyncActivityHandleForTaskToken
    (client : Client) (taskToken : ByteArray) (resourceId : String := "") :
    Except Temporal.AsyncActivityHandle.Error
      Temporal.AsyncActivityHandle.TaskTokenHandle := do
  let identity ← Temporal.AsyncActivityHandle.TaskTokenIdentity.create
    client.config.temporalNamespace taskToken resourceId
  Temporal.AsyncActivityHandle.TaskTokenHandle.ofService
    client.service identity client.config.identity

private def validateScheduleId (scheduleId : String) : Except Error Unit :=
  Config.validateField .scheduleId scheduleId

private def scheduleHandle
    (client : Client) (scheduleId : String) : Except Error ScheduleHandle := do
  validateScheduleId scheduleId
  pure (.mk client.config.temporalNamespace scheduleId client.config.identity
    client.service client.requestIds)

/-- Obtain a capability for an existing Schedule without issuing an RPC. -/
def getScheduleHandle
    (client : Client) (scheduleId : String) : Except Error ScheduleHandle :=
  client.scheduleHandle scheduleId

/-- Create one durable Schedule and retain its initial conflict token. -/
def createSchedule
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : ScheduleCreateOptions) : IO (Except Error CreatedSchedule) := do
  let handle ← match client.scheduleHandle options.scheduleId with
    | .ok handle => pure handle
    | .error error => return .error error
  let requestId ← match ← handle.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  match ← client.service.createSchedule cancellation {
      «namespace» := client.config.temporalNamespace
      schedule_id := options.scheduleId
      schedule := some options.schedule
      initial_patch := options.initialPatch
      identity := client.config.identity
      request_id := requestId
      memo := options.memo
      search_attributes := options.searchAttributes
    } with
  | .ok response => pure (.ok {
      handle
      conflictToken := response.conflict_token
    })
  | .error error => pure (.error (.schedule error))

/-- Trusted fake-service constructor used by deterministic adapters/tests. -/
def ofService
    (service : Service)
    (config : Config)
    (requestIds : RequestIdGenerator)
    (startEffects : Temporal.ExactStart.Effects := defaultStartEffects)
    (interceptors : Array Temporal.ClientInterceptor.Interceptor := #[]) :
    Except Error Client := do
  config.validate
  let service := Temporal.ClientInterceptor.intercept service interceptors
  let scope := trustedScope service config.temporalNamespace
  let scopedService := scopedHandleService scope service
  pure (.mk config scopedService none
    (fun request => Temporal.ExactStart.startWithOwnership
      scope startEffects .plain request)
    (eagerStartWithScope scope startEffects)
    (Temporal.ExactStart.replayUncertainStart scope)
    requestIds)

/--
Create a façade over one exact low-level client while delegating only the
initial namespace-identity probe. The probe cannot substitute another Client
or service owner: the returned façade and every later exact-start generation
remain backed by `client`. Production callers should use `create`.
-/
def createWithNamespaceProbe
    (client : WireClient)
    (config : Config)
    (requestIds : RequestIdGenerator)
    (probe : String → IO (Except ClientError String))
    (startEffects : Temporal.ExactStart.Effects := defaultStartEffects)
    (interceptors : Array Temporal.ClientInterceptor.Interceptor := #[]) :
    IO (Except Error Client) := do
  match config.validate with
  | .error error => return .error error
  | .ok () => pure ()
  let namespaceIdentity ← match ← probe config.temporalNamespace with
    | .ok identity => pure identity
    | .error error => return .error (.exactStart error)
  if namespaceIdentity.isEmpty ||
      256 < namespaceIdentity.toUTF8.size then
    return .error (.exactStart .invalidNamespaceResponse)
  let finish (wire : WireClient) (config : Config) : Client :=
    let scope := productionScope wire config.temporalNamespace
      namespaceIdentity interceptors
    let rawService := Temporal.ClientInterceptor.intercept wire.service interceptors
    let service := scopedHandleService scope rawService
    .mk config service (some namespaceIdentity)
      (fun request => Temporal.ExactStart.startWithOwnership
        scope startEffects .plain request)
      (eagerStartWithScope scope startEffects)
      (Temporal.ExactStart.replayUncertainStart scope)
      requestIds
  -- Inherit an existing wire decorator so every prepared Start entry point
  -- sees the storage configuration, without adding a second traversal.
  if config.externalStorage.isNone && client.externalStorage.isSome then
    return .ok (finish client { config with externalStorage := client.externalStorage })
  let storage : Except Temporal.ExternalStorage.Error
      Temporal.ExternalStorage.Config := match config.externalStorage with
    | some storage => .ok storage
    | none => Temporal.ExternalStorage.Config.create #[]
  match storage with
  | .error error =>
      pure (.error (.externalStorageConfiguration (reprStr error)))
  | .ok storage =>
    match Temporal.WorkflowClient.Client.withExternalStorage client storage {
        target := some (.workflow {
          temporalNamespace := config.temporalNamespace
        })
      } with
    | .ok client => pure (.ok (finish client config))
    | .error error =>
        pure (.error (.externalStorageConfiguration (reprStr error)))

/--
Create a production façade over an existing low-level client. The namespace
is probed once, then every exact-start generation must observe the same
immutable namespace identity before it may issue an RPC.
-/
def create
    (client : WireClient)
    (config : Config)
    (requestIds : RequestIdGenerator)
    (startEffects : Temporal.ExactStart.Effects := defaultStartEffects)
    (interceptors : Array Temporal.ClientInterceptor.Interceptor := #[]) :
    IO (Except Error Client) :=
  createWithNamespaceProbe client config requestIds (fun temporalNamespace => do
    client.service.namespaceIdentity temporalNamespace) startEffects interceptors

private def validateStart
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (options : WorkflowOptions) : Except Error String := do
  Config.validateField .workflowType workflow.name
  Config.validateField .workflowId options.workflowId
  let taskQueue := options.taskQueue.getD client.config.defaultTaskQueue
  Config.validateField .taskQueue taskQueue
  options.validate
  pure taskQueue

private def validateSignalWithStart
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (signalName : String)
    (options : SignalWithStartOptions) : Except Error String := do
  Config.validateField .signalName signalName
  client.validateStart workflow options.workflowOptions

private def validateUpdateText
    (field : Temporal.WorkflowHandle.RequestField)
    (value : String) : Except Error Unit := do
  unless Temporal.Identifiers.isSafeNonBlank value do
    throw (.handle (.invalidRequest field value))

private def validateUpdateWithStart
    (client : Client)
    (workflow : WorkflowDefinition Input WorkflowResult)
    (update : Temporal.WorkflowHandle.UpdateDefinition UpdateInput UpdateResult)
    (updateOptions : Temporal.WorkflowHandle.UpdateOptions)
    (options : UpdateWithStartOptions) : Except Error String := do
  let taskQueue ← client.validateStart workflow options.workflowOptions
  options.validatePolicies
  validateUpdateText .updateName update.name
  validateUpdateText .updateId updateOptions.updateId
  validateUpdateText .requestId updateOptions.requestId
  pure taskQueue

private def nextRequestIdFrom
    (generator : RequestIdGenerator) : IO (Except Error String) := do
  let generated : Except Error String ← try
    pure (.ok (← generator.next) : Except Error String)
  catch _ =>
    pure (.error .requestIdGeneration : Except Error String)
  match generated with
  | .error error => pure (.error error)
  | .ok requestId =>
      match Config.validateField .requestId requestId with
      | .ok () => pure (.ok requestId)
      | .error error => pure (.error error)

private def nextRequestId (client : Client) : IO (Except Error String) :=
  nextRequestIdFrom client.requestIds

private def zeroDuration : Duration := {}

private def durationIsPositive (duration : Duration) : Bool :=
  duration.seconds > 0 || duration.nanos > 0

private def durationBefore (left right : Duration) : Bool :=
  left.seconds < right.seconds ||
    (left.seconds == right.seconds && left.nanos < right.nanos)

private def requestExecutionTimeout (options : WorkflowOptions) : Duration :=
  options.workflowExecutionTimeout.getD zeroDuration

private def requestRunTimeout (options : WorkflowOptions) : Duration :=
  let execution := requestExecutionTimeout options
  options.workflowRunTimeout.getD
    (if durationIsPositive execution then execution else zeroDuration)

private def requestTaskTimeout (options : WorkflowOptions) : Duration :=
  let run := requestRunTimeout options
  let requested := options.workflowTaskTimeout.getD { seconds := 10 }
  if durationIsPositive run && durationBefore run requested then run
  else requested

private def hundredfoldCapped (duration : Duration) : Duration :=
  let nanosPerSecond : Nat := 1_000_000_000
  let maximumSeconds : Nat := 315_576_000_000
  let totalNanos :=
    duration.seconds.toInt.toNat * nanosPerSecond +
      duration.nanos.toInt.toNat
  let capped := min (totalNanos * 100) (maximumSeconds * nanosPerSecond)
  {
    seconds := Int64.ofNat (capped / nanosPerSecond)
    nanos := Int32.ofNat (capped % nanosPerSecond)
  }

private def requestRetryPolicy
    (policy : Option RetryPolicy) : Option RetryPolicy :=
  policy.map fun policy =>
    let initial := policy.initial_interval.getD { seconds := 1 }
    {
      policy with
      initial_interval := some initial
      backoff_coefficient :=
        if policy.backoff_coefficient == 0.0 then 2.0
        else policy.backoff_coefficient
      maximum_interval := some <|
        policy.maximum_interval.getD (hundredfoldCapped initial)
    }

private def filteredPayloadMap
    (fields : Std.HashMap String _root_.temporal.api.common.v1.Payload) :
    Std.HashMap String _root_.temporal.api.common.v1.Payload :=
  fields.toList.foldl (fun retained (key, payload) =>
    if retainedStartMapPayload payload then retained.insert key payload
    else retained) {}

private def requestMemo (memo : Option Memo) : Option Memo := do
  let memo ← memo
  let fields := filteredPayloadMap memo.fields
  if fields.isEmpty then none else some { memo with fields }

private def requestSearchAttributes
    (attributes : Option SearchAttributes) : Option SearchAttributes := do
  let attributes ← attributes
  let indexedFields := filteredPayloadMap attributes.indexed_fields
  if indexedFields.isEmpty then none
  else some { attributes with indexed_fields := indexedFields }

private def linksEqual (left right : Link) : Bool :=
  match
      _root_.temporal.api.common.v1.Link.encodeWithOptions
        Protobuf.Encoding.EncodeOptions.withDeterministic left,
      _root_.temporal.api.common.v1.Link.encodeWithOptions
        Protobuf.Encoding.EncodeOptions.withDeterministic right with
  | .ok left, .ok right => left == right
  | _, _ => false

private def nexusCallbackLinks (callbacks : Array Callback) : Array Link :=
  callbacks.foldl (fun links callback =>
    match callback.variant with
    | some (.nexus _) => links ++ callback.links
    | _ => links) #[]

private def requestLinks
    (callbacks : Array Callback) (links : Array Link) : Array Link :=
  let callbackLinks := nexusCallbackLinks callbacks
  links.filter fun link => !callbackLinks.any (linksEqual link)

private def lowercaseCallbackHeaders
    (header : Std.HashMap String String) : Std.HashMap String String :=
  header.toList.foldl (fun normalized (key, value) =>
    normalized.insert key.toLower value) {}

private def requestCallbacks (callbacks : Array Callback) : Array Callback :=
  callbacks.map fun callback =>
    match callback.variant with
    | some (.nexus nexus) =>
        { callback with variant := some (.nexus {
          nexus with header := lowercaseCallbackHeaders nexus.header
        }) }
    | _ => callback

private def startRequest
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (options : WorkflowOptions)
    (taskQueue requestId : String)
    (input : Input)
    (requestEagerExecution : Bool := false) : Except Error StartRequest := do
  let encodedInput ← workflow.inputConverter.encode input
    |>.mapError Error.payloadCodec
  let callbacks := requestCallbacks options.completionCallbacks
  pure {
  «namespace» := client.config.temporalNamespace
  workflow_id := options.workflowId
  workflow_type := some { name := workflow.name }
  task_queue := some {
    name := taskQueue
    kind := Temporal.Proto.taskQueueKindNormal
    normal_name := ""
  }
  input := some encodedInput
  workflow_execution_timeout := some (requestExecutionTimeout options)
  workflow_run_timeout := some (requestRunTimeout options)
  workflow_task_timeout := some (requestTaskTimeout options)
  identity := client.config.identity
  request_id := requestId
  workflow_id_reuse_policy := Temporal.Proto.workflowIdReuseRejectDuplicate
  workflow_id_conflict_policy := Temporal.Proto.workflowIdConflictFail
  retry_policy := requestRetryPolicy options.retryPolicy
  cron_schedule := options.cronSchedule
  memo := requestMemo options.memo
  search_attributes := requestSearchAttributes options.searchAttributes
  header := some (options.header.getD {})
  request_eager_execution := requestEagerExecution
  workflow_start_delay :=
    if options.cronSchedule.isEmpty then
      some (options.workflowStartDelay.getD zeroDuration)
    else none
  completion_callbacks := callbacks
  user_metadata := options.userMetadata
  links := requestLinks callbacks options.links
  versioning_override := options.versioningOverride
  priority := options.priority
  time_skipping_config := options.timeSkippingConfig
}

/--
Build the canonical Schedule action for one typed Workflow definition. The
same timeout, Retry Policy, payload, Search Attribute, versioning, and Priority
validation/defaulting used by ordinary typed Starts is applied before an action
can enter a Schedule.
-/
def scheduleWorkflowAction
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (input : Input) (options : ScheduleWorkflowOptions) :
    Except Error ScheduleAction := do
  Config.validateField .workflowType workflow.name
  Config.validateField .workflowId options.workflowId
  let taskQueue := options.taskQueue.getD client.config.defaultTaskQueue
  Config.validateField .taskQueue taskQueue
  let workflowOptions : WorkflowOptions := {
    workflowId := options.workflowId
    taskQueue := some taskQueue
    workflowExecutionTimeout := options.workflowExecutionTimeout
    workflowRunTimeout := options.workflowRunTimeout
    workflowTaskTimeout := options.workflowTaskTimeout
    retryPolicy := options.retryPolicy
    memo := options.memo
    searchAttributes := options.searchAttributes
    header := options.header
    userMetadata := options.userMetadata
    versioningOverride := options.versioningOverride
    priority := options.priority
  }
  workflowOptions.validate
  unless options.workflowIdReusePolicy ==
        Temporal.Proto.workflowIdReuseAllowDuplicate ||
      options.workflowIdReusePolicy ==
        Temporal.Proto.workflowIdReuseAllowDuplicateFailedOnly ||
      options.workflowIdReusePolicy ==
        Temporal.Proto.workflowIdReuseRejectDuplicate do
    throw (.invalidScheduleWorkflowReusePolicy
      options.workflowIdReusePolicy.toInt32)
  pure {
    action := some (.start_workflow {
      workflow_id := options.workflowId
      workflow_type := some { name := workflow.name }
      task_queue := some {
        name := taskQueue
        kind := Temporal.Proto.taskQueueKindNormal
      }
      input := some (← workflow.inputConverter.encode input
        |>.mapError Error.payloadCodec)
      workflow_execution_timeout := some
        (requestExecutionTimeout workflowOptions)
      workflow_run_timeout := some (requestRunTimeout workflowOptions)
      workflow_task_timeout := some (requestTaskTimeout workflowOptions)
      workflow_id_reuse_policy := options.workflowIdReusePolicy
      retry_policy := requestRetryPolicy options.retryPolicy
      memo := requestMemo options.memo
      search_attributes := requestSearchAttributes options.searchAttributes
      header := some (options.header.getD {})
      user_metadata := options.userMetadata
      versioning_override := options.versioningOverride
      priority := options.priority
    })
  }

private def signalWithStartRequest
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (options : SignalWithStartOptions)
    (taskQueue requestId : String)
    (workflowInput : Input)
    (signalInput : SignalInput)
    (signal : Temporal.WorkflowHandle.SignalDefinition SignalInput) :
    Except Error SignalWithStartRequest := do
  let encodedWorkflowInput ← workflow.inputConverter.encode workflowInput
    |>.mapError Error.payloadCodec
  let encodedSignalInput ← signal.inputConverter.encode signalInput
    |>.mapError Error.payloadCodec
  let workflowOptions := options.workflowOptions
  pure {
    «namespace» := client.config.temporalNamespace
    workflow_id := options.workflowId
    workflow_type := some { name := workflow.name }
    task_queue := some {
      name := taskQueue
      kind := Temporal.Proto.taskQueueKindNormal
      normal_name := ""
    }
    input := some encodedWorkflowInput
    workflow_execution_timeout := some
      (requestExecutionTimeout workflowOptions)
    workflow_run_timeout := some (requestRunTimeout workflowOptions)
    workflow_task_timeout := some (requestTaskTimeout workflowOptions)
    identity := client.config.identity
    request_id := requestId
    workflow_id_reuse_policy := Temporal.Proto.workflowIdReuseAllowDuplicate
    workflow_id_conflict_policy := Temporal.Proto.workflowIdConflictUseExisting
    signal_name := signal.name
    signal_input := some encodedSignalInput
    retry_policy := requestRetryPolicy options.retryPolicy
    cron_schedule := options.cronSchedule
    memo := requestMemo options.memo
    search_attributes := requestSearchAttributes options.searchAttributes
    header := some (options.header.getD {})
    workflow_start_delay :=
      if options.cronSchedule.isEmpty then
        some (options.workflowStartDelay.getD zeroDuration)
      else none
    user_metadata := options.userMetadata
    links := options.links
    versioning_override := options.versioningOverride
    priority := options.priority
    time_skipping_config := options.timeSkippingConfig
  }

private def updateWithStartRequest
    (client : Client)
    (workflow : WorkflowDefinition Input WorkflowResult)
    (workflowInput : Input)
    (update : Temporal.WorkflowHandle.UpdateDefinition UpdateInput UpdateResult)
    (updateInput : UpdateInput)
    (updateOptions : Temporal.WorkflowHandle.UpdateOptions)
    (options : UpdateWithStartOptions)
    (taskQueue startRequestId : String)
    (waitFor : UpdateWithStartWaitStage) : Except Error UpdateWithStartRequest := do
  let baseStart ← client.startRequest workflow options.workflowOptions
    taskQueue startRequestId workflowInput
  let start : Temporal.WorkflowClient.StartRequest := {
    baseStart with
    workflow_id_reuse_policy := options.workflowIdReusePolicy
    workflow_id_conflict_policy := options.workflowIdConflictPolicy
    cron_schedule := ""
    request_eager_execution := false
    workflow_start_delay := none
    on_conflict_options := options.onConflictOptions
  }
  let encodedUpdateInput ← update.inputConverter.encode updateInput
    |>.mapError Error.payloadCodec
  let updateRequest : Temporal.WorkflowClient.UpdateRequest := {
    «namespace» := client.config.temporalNamespace
    workflow_execution := some {
      workflow_id := options.workflowId
      run_id := ""
    }
    first_execution_run_id := ""
    wait_policy := some { lifecycle_stage := waitFor.toWire }
    request := some {
      «meta» := some {
        update_id := updateOptions.updateId
        identity := client.config.identity
      }
      input := some {
        header := updateOptions.header
        name := update.name
        args := some encodedUpdateInput
      }
      request_id := updateOptions.requestId
      completion_callbacks := updateOptions.completionCallbacks
      links := updateOptions.links
    }
  }
  pure {
    «namespace» := client.config.temporalNamespace
    operations := #[
      { operation := some (.start_workflow start) },
      { operation := some (.update_workflow updateRequest) },
    ]
    resource_id := options.workflowId
  }

private def signalWithStartMayHaveCommitted : ClientError → Bool
  | .interceptor _ | .eagerTaskHandoff _ => false
  | .invalidSignalWithStartResponse | .invalidStartResponse => true
  | .invalidResetResponse => false
  | .invalidNamespaceRequest
  | .invalidNamespaceResponse
  | .invalidDescribeResponse
  | .invalidQueryRequest
  | .invalidQueryResponse
  | .invalidListRequest
  | .invalidCountRequest
  | .invalidScheduleRequest
  | .invalidWorkerDeploymentRequest
  | .invalidActivityRequest
  | .invalidActivityResponse
  | .invalidNexusOperationRequest
  | .invalidNexusOperationResponse
  | .invalidBatchOperationRequest
  | .invalidBatchOperationResponse
  | .invalidWorkflowRuleRequest
  | .invalidWorkflowRuleResponse
  | .invalidWorkerVisibilityRequest
  | .invalidWorkerVisibilityResponse
  | .invalidTaskQueueRequest
  | .invalidWorkerConfigRequest
  | .invalidWorkerConfigResponse
  | .invalidTimeSkippingPollRequest
  | .invalidTimeSkippingPollResponse
  | .invalidHistoryResponse
  | .invalidRawHistory
  | .unsupportedHistoryEncoding _ => false
  | .transport .requestEncoding
  | .transport .channelDraining
  | .transport .channelClosed
  | .transport .scopeClosed => false
  | .transport (.rpc status _) =>
      status.code == .cancelled ||
      status.code == .unknown ||
      status.code == .deadlineExceeded ||
      status.code == .resourceExhausted ||
      status.code == .aborted ||
      status.code == .internal ||
      status.code == .unavailable ||
      status.code == .dataLoss
  | .transport .actionFailed
  | .transport .localDeadlineExceeded
  | .transport .ownerCancelled
  | .transport .supervisorInvariant
  | .transport .responseDecoding
  | .transport .callActionFailed
  | .transport .cleanupUncertain => true

private def activityStartMayHaveCommitted : ClientError → Bool
  | .invalidActivityResponse => true
  | .transport (.rpc status _) =>
      status.code == .cancelled || status.code == .unknown ||
      status.code == .deadlineExceeded || status.code == .resourceExhausted ||
      status.code == .aborted || status.code == .internal ||
      status.code == .unavailable || status.code == .dataLoss
  | .transport .actionFailed
  | .transport .localDeadlineExceeded
  | .transport .ownerCancelled
  | .transport .supervisorInvariant
  | .transport .responseDecoding
  | .transport .callActionFailed
  | .transport .cleanupUncertain => true
  | _ => false

private def standaloneActivityRequest
    (client : Client)
    (activity : Temporal.Activity.Definition Input Output)
    (input : Input)
    (options : StandaloneActivityOptions)
    (taskQueue requestId : String) :
    Except Error Temporal.WorkflowClient.StartActivityExecutionRequest := do
  let encoded ← activity.inputConverter.encode input
    |>.mapError Error.payloadCodec
  pure {
    «namespace» := client.config.temporalNamespace
    identity := client.config.identity
    request_id := requestId
    activity_id := options.activityId
    activity_type := some { name := activity.name }
    task_queue := some {
      name := taskQueue
      kind := Temporal.Proto.taskQueueKindNormal
    }
    schedule_to_close_timeout := options.scheduleToCloseTimeout
    schedule_to_start_timeout := options.scheduleToStartTimeout
    start_to_close_timeout := options.startToCloseTimeout
    heartbeat_timeout := options.heartbeatTimeout
    retry_policy := options.retryPolicy
    input := some encoded
    id_reuse_policy := options.idReusePolicy
    id_conflict_policy := options.idConflictPolicy
    search_attributes := options.searchAttributes
    header := options.header
    user_metadata := options.userMetadata
    priority := options.priority
    completion_callbacks := options.completionCallbacks
    links := options.links
    on_conflict_options := options.onConflictOptions
    start_delay := options.startDelay
  }

private def standaloneActivityHandle
    (client : Client)
    (activityId runId : String)
    (converter : Temporal.PayloadCodec.DataConverter Output) :
    StandaloneActivityHandle Output :=
  .mk {
    temporalNamespace := client.config.temporalNamespace
    activityId
    runId
  } client.service client.config.identity client.requestIds converter

/-- Start a typed namespace-scoped Activity and return an exact-run handle. -/
def startStandaloneActivity
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (activity : Temporal.Activity.Definition Input Output)
    (input : Input)
    (options : StandaloneActivityOptions) :
    IO (Except Error (StandaloneActivityStartResult Output)) := do
  match Config.validateField .activityType activity.name with
  | .error error => return .error error
  | .ok () => pure ()
  match Config.validateField .activityId options.activityId with
  | .error error => return .error error
  | .ok () => pure ()
  let taskQueue := options.taskQueue.getD client.config.defaultTaskQueue
  match Config.validateField .taskQueue taskQueue with
  | .error error => return .error error
  | .ok () => pure ()
  match options.validate with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← client.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  let request ← match standaloneActivityRequest client activity input options
      taskQueue requestId with
    | .ok request => pure request
    | .error error => return .error error
  match ← client.service.startActivityExecution cancellation request with
  | .ok response =>
      let handle := standaloneActivityHandle client options.activityId
        response.run_id activity.outputConverter
      pure (.ok (.confirmed {
        handle
        started := response.started
        link := response.link
      }))
  | .error error =>
      if activityStartMayHaveCommitted error then
        pure (.ok (.uncertain request))
      else
        pure (.error (.activity error))

/-- Replay exactly the immutable request retained by an uncertain Activity Start. -/
def replayStandaloneActivityStart
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (activity : Temporal.Activity.Definition Input Output)
    (request : Temporal.WorkflowClient.StartActivityExecutionRequest) :
    IO (Except Error (StandaloneActivityStartResult Output)) := do
  unless request.«namespace» == client.config.temporalNamespace &&
      request.identity == client.config.identity &&
      request.activity_type.any (·.name == activity.name) do
    return .error (.invalidActivityOptions "retained Start request mismatch")
  match ← client.service.startActivityExecution cancellation request with
  | .ok response =>
      pure (.ok (.confirmed {
        handle := standaloneActivityHandle client request.activity_id
          response.run_id activity.outputConverter
        started := response.started
        link := response.link
      }))
  | .error error =>
      if activityStartMayHaveCommitted error then pure (.ok (.uncertain request))
      else pure (.error (.activity error))

private def nexusOperationStartMayHaveCommitted : ClientError → Bool
  | .invalidNexusOperationResponse => true
  | .transport (.rpc status _) =>
      status.code == .cancelled || status.code == .unknown ||
      status.code == .deadlineExceeded || status.code == .resourceExhausted ||
      status.code == .aborted || status.code == .internal ||
      status.code == .unavailable || status.code == .dataLoss
  | .transport .actionFailed
  | .transport .localDeadlineExceeded
  | .transport .ownerCancelled
  | .transport .supervisorInvariant
  | .transport .responseDecoding
  | .transport .callActionFailed
  | .transport .cleanupUncertain => true
  | _ => false

private def validateStandaloneNexusOperationOptions
    (options : StandaloneNexusOperationOptions) : Except Error Unit := do
  for (field, value) in [
      (DurationField.nexusScheduleToCloseTimeout,
        some options.scheduleToCloseTimeout),
      (.nexusScheduleToStartTimeout, options.scheduleToStartTimeout),
      (.nexusStartToCloseTimeout, options.startToCloseTimeout)] do
    match WorkflowOptions.validateDuration field value with
    | .ok () => pure ()
    | .error _ =>
        throw (.invalidNexusOperationOptions s!"invalid duration: {repr field}")
  match WorkflowOptions.validateSearchAttributes options.searchAttributes with
  | .ok () => pure ()
  | .error _ =>
      throw (.invalidNexusOperationOptions "invalid Nexus search attributes")
  unless options.idReusePolicy.toInt32 >= 1 && options.idReusePolicy.toInt32 <= 3 do
    throw (.invalidNexusOperationOptions "unsupported Nexus operation ID reuse policy")
  unless options.idConflictPolicy.toInt32 == 1 ||
      options.idConflictPolicy.toInt32 == 2 do
    throw (.invalidNexusOperationOptions "unsupported Nexus operation ID conflict policy")
  for (key, _) in options.nexusHeader.toList do
    unless Temporal.Identifiers.isSafeNonBlank key do
      throw (.invalidNexusOperationOptions "Nexus header contains an invalid key")

private def standaloneNexusOperationRequest
    (client : Client) (definition : Temporal.Nexus.Definition Input Output)
    (input : _root_.temporal.api.common.v1.Payload)
    (options : StandaloneNexusOperationOptions)
    (requestId : String) :
    Temporal.WorkflowClient.StartNexusOperationExecutionRequest := {
    «namespace» := client.config.temporalNamespace
    identity := client.config.identity
    request_id := requestId
    operation_id := options.operationId
    endpoint := options.endpoint
    service := definition.service
    operation := definition.operation
    schedule_to_close_timeout := some options.scheduleToCloseTimeout
    schedule_to_start_timeout := options.scheduleToStartTimeout
    start_to_close_timeout := options.startToCloseTimeout
    input := some input
    id_reuse_policy := options.idReusePolicy
    id_conflict_policy := options.idConflictPolicy
    search_attributes := options.searchAttributes
    nexus_header := options.nexusHeader
    user_metadata := options.userMetadata
  }

private def standaloneNexusOperationHandle
    (client : Client) (operationId runId : String)
    (converter : Temporal.PayloadCodec.DataConverter Output) :
    StandaloneNexusOperationHandle Output :=
  .mk {
    temporalNamespace := client.config.temporalNamespace
    operationId
    runId
  } client.service client.config.identity client.requestIds converter

/-- Start a typed namespace-scoped Nexus operation and return an exact-run handle. -/
def startStandaloneNexusOperation
    (client : Client) (cancellation : Grpc.Cancellation)
    (definition : Temporal.Nexus.Definition Input Output) (input : Input)
    (options : StandaloneNexusOperationOptions) :
    IO (Except Error (StandaloneNexusOperationStartResult Output)) := do
  for (field, value) in [
      (Field.nexusOperationId, options.operationId),
      (.nexusEndpoint, options.endpoint),
      (.nexusService, definition.service),
      (.nexusOperation, definition.operation)] do
    match Config.validateField field value with
    | .error error => return .error error
    | .ok () => pure ()
  match validateStandaloneNexusOperationOptions options with
  | .error error => return .error error
  | .ok () => pure ()
  let encoded ← match definition.inputConverter.encode input with
    | .ok encoded => pure encoded
    | .error error => return .error (.payloadCodec error)
  if encoded.payloads.size != 1 then
    return .error (.invalidNexusOperationOptions
      s!"Nexus input converter produced {encoded.payloads.size} payloads; exactly one is required")
  let requestId ← match ← client.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  let request := standaloneNexusOperationRequest client definition
    encoded.payloads[0]! options requestId
  match ← client.service.startNexusOperationExecution cancellation request with
  | .ok response => pure (.ok (.confirmed {
      handle := standaloneNexusOperationHandle client options.operationId
        response.run_id definition.outputConverter
      started := response.started
    }))
  | .error error =>
      if nexusOperationStartMayHaveCommitted error then
        pure (.ok (.uncertain request))
      else pure (.error (.nexusOperation error))

/-- Replay exactly the immutable request retained by an uncertain Nexus Start. -/
def replayStandaloneNexusOperationStart
    (client : Client) (cancellation : Grpc.Cancellation)
    (definition : Temporal.Nexus.Definition Input Output)
    (request : Temporal.WorkflowClient.StartNexusOperationExecutionRequest) :
    IO (Except Error (StandaloneNexusOperationStartResult Output)) := do
  unless request.«namespace» == client.config.temporalNamespace &&
      request.identity == client.config.identity &&
      request.service == definition.service &&
      request.operation == definition.operation do
    return .error (.invalidNexusOperationOptions "retained Start request mismatch")
  match ← client.service.startNexusOperationExecution cancellation request with
  | .ok response => pure (.ok (.confirmed {
      handle := standaloneNexusOperationHandle client request.operation_id
        response.run_id definition.outputConverter
      started := response.started
    }))
  | .error error =>
      if nexusOperationStartMayHaveCommitted error then pure (.ok (.uncertain request))
      else pure (.error (.nexusOperation error))

private def BatchOperation.toWire
    (operation : BatchOperation) (identity : String) :
    _root_.temporal.api.workflowservice.v1.StartBatchOperationRequest.operation_Type :=
  match operation with
  | .terminateWorkflows options =>
      .termination_operation { options with identity }
  | .signalWorkflows options =>
      .signal_operation { options with identity }
  | .cancelWorkflows => .cancellation_operation { identity }
  | .deleteWorkflows => .deletion_operation { identity }
  | .resetWorkflows options => .reset_operation { options with identity }
  | .updateWorkflowOptions options =>
      .update_workflow_options_operation { options with identity }
  | .unpauseActivities options =>
      .unpause_activities_operation { options with identity }
  | .resetActivities options =>
      .reset_activities_operation { options with identity }
  | .updateActivityOptions options =>
      .update_activity_options_operation { options with identity }
  | .cancelActivities reason =>
      .cancel_activities_operation { identity, reason }
  | .terminateActivities reason =>
      .terminate_activities_operation { identity, reason }
  | .deleteActivities => .delete_activities_operation {}

private def validBatchReason (reason : String) : Bool :=
  Temporal.Identifiers.isSafeNonBlank reason

private def validateBatchOperation
    (options : StartBatchOperationOptions) : Except Error Unit := do
  Config.validateField .batchJobId options.jobId
  unless validBatchReason options.reason do
    throw (.invalidBatchOperationOptions "Batch Operation reason is invalid")
  unless options.maxOperationsPerSecond.isFinite &&
      options.maxOperationsPerSecond >= 0.0 do
    throw (.invalidBatchOperationOptions "Batch Operation rate limit is invalid")
  match options.target with
  | .visibilityQuery query =>
      unless Temporal.Identifiers.isSafeNonBlank query do
        throw (.invalidBatchOperationOptions "visibility query is invalid")
  | .executions values =>
      if values.isEmpty then
        throw (.invalidBatchOperationOptions "Batch Operation has no executions")
      for execution in values do
        unless Temporal.Identifiers.isSafeNonBlank execution.business_id &&
            (execution.type.toInt32 == 1 || execution.type.toInt32 == 2) do
          throw (.invalidBatchOperationOptions "Batch target identity is invalid")
  match options.operation with
  | .signalWorkflows signal =>
      unless Temporal.Identifiers.isSafeNonBlank signal.signal do
        throw (.invalidBatchOperationOptions "Batch Signal name is invalid")
  | .cancelActivities reason | .terminateActivities reason =>
      unless reason.isEmpty || validBatchReason reason do
        throw (.invalidBatchOperationOptions "Batch Activity reason is invalid")
  | _ => pure ()

/-- Start a validated Batch Operation and return its durable job handle. -/
def startBatchOperation
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : StartBatchOperationOptions) :
    IO (Except Error BatchOperationHandle) := do
  match validateBatchOperation options with
  | .error error => return .error error
  | .ok () => pure ()
  let (visibilityQuery, targetExecutions) := match options.target with
    | .visibilityQuery query => (query, #[])
    | .executions executions => ("", executions)
  match ← client.service.startBatchOperation cancellation {
      «namespace» := client.config.temporalNamespace
      visibility_query := visibilityQuery
      job_id := options.jobId
      reason := options.reason
      target_executions := targetExecutions
      max_operations_per_second := options.maxOperationsPerSecond
      operation := some (BatchOperation.toWire options.operation client.config.identity)
    } with
  | .ok () => pure (.ok (.mk client.config.temporalNamespace options.jobId
      client.service client.config.identity))
  | .error error => pure (.error (.batchOperation error))

private def validateWorkflowRuleSpec
    (spec : WorkflowRuleSpec) : Except Error Unit := do
  Config.validateField .workflowRuleId spec.id
  unless spec.trigger.isSome do
    throw (.invalidWorkflowRuleOptions "Workflow Rule has no trigger")
  if spec.actions.isEmpty then
    throw (.invalidWorkflowRuleOptions "Workflow Rule has no actions")
  for action in spec.actions do
    unless action.variant.isSome do
      throw (.invalidWorkflowRuleOptions "Workflow Rule contains an empty action")
  unless spec.visibility_query.isEmpty ||
      Temporal.Identifiers.isSafeNonBlank spec.visibility_query do
    throw (.invalidWorkflowRuleOptions "Workflow Rule visibility query is invalid")

/-- Create one durable Workflow Rule with an SDK-generated idempotency key. -/
def createWorkflowRule
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : CreateWorkflowRuleOptions) : IO (Except Error CreatedWorkflowRule) := do
  match validateWorkflowRuleSpec options.spec with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← client.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  match ← client.service.createWorkflowRule cancellation {
      «namespace» := client.config.temporalNamespace
      spec := some options.spec
      force_scan := options.forceScan
      request_id := requestId
      identity := client.config.identity
      description := options.description
    } with
  | .error error => pure (.error (.workflowRule error))
  | .ok response =>
      let some rule := response.rule
        | return .error .invalidWorkflowRuleDescription
      unless rule.spec.any (·.id == options.spec.id) do
        return .error .invalidWorkflowRuleDescription
      pure (.ok {
        handle := .mk client.config.temporalNamespace options.spec.id
          client.service client.config.identity
        rule
        batchJobId := if response.job_id.isEmpty then none else some response.job_id
      })

/-- Evaluate an inline Workflow Rule specification against one Workflow execution. -/
def triggerWorkflowRuleSpec
    (client : Client) (cancellation : Grpc.Cancellation)
    (execution : WorkflowExecution) (spec : WorkflowRuleSpec) :
    IO (Except Error Bool) := do
  unless Temporal.Identifiers.isSafeNonBlank execution.workflow_id &&
      spec.trigger.isSome && !spec.actions.isEmpty &&
      spec.actions.all (·.variant.isSome) do
    return .error (.invalidWorkflowRuleOptions "inline Workflow Rule is invalid")
  match ← client.service.triggerWorkflowRule cancellation {
      «namespace» := client.config.temporalNamespace
      execution := some execution
      identity := client.config.identity
      rule := some (.spec spec)
    } with
  | .ok response => pure (.ok response.applied)
  | .error error => pure (.error (.workflowRule error))

end Client

namespace StandaloneActivityHandle

def describe
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation)
    (includeInput := false) (includeOutcome := false)
    (includeHeartbeatDetails := false) (includeLastFailure := false) :
    IO (Except Error ActivityExecutionDescription) := do
  match ← handle.service.describeActivityExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
      include_input := includeInput
      include_outcome := includeOutcome
      include_heartbeat_details := includeHeartbeatDetails
      include_last_failure := includeLastFailure
    } with
  | .error error => pure (.error (.activity error))
  | .ok response =>
      if response.run_id != handle.identity.runId ||
          !response.info.any (fun info =>
            info.activity_id == handle.identity.activityId &&
              info.run_id == handle.identity.runId) then
        pure (.error .invalidActivityOutcome)
      else pure (.ok response)

def result
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation)
    (failureLimits : Temporal.Failure.Limits := Temporal.Failure.defaultLimits) :
    IO (Except Error (StandaloneActivityOutcome Output)) := do
  match ← handle.service.pollActivityExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
    } with
  | .error error => pure (.error (.activity error))
  | .ok response =>
      if response.run_id != handle.identity.runId then
        return .error .invalidActivityOutcome
      let some outcome := response.outcome
        | return .error .invalidActivityOutcome
      match outcome.value with
      | some (.result payloads) =>
          match handle.converter.decode payloads with
          | .ok output => pure (.ok (.completed output))
          | .error error => pure (.error (.payloadCodec error))
      | some (.failure wire) =>
          match Temporal.Failure.fromWire wire failureLimits with
          | .ok failure => pure (.ok (.failed failure outcome.retry_state.toInt32))
          | .error error => pure (.error (.activityFailureDecoding error))
      | none => pure (.error .invalidActivityOutcome)

private def controlRequestId
    (handle : StandaloneActivityHandle Output) : IO (Except Error String) :=
  Client.nextRequestIdFrom handle.requestIds

def requestCancel
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation) (reason : String := "") :
    IO (Except Error Unit) := do
  let requestId ← match ← controlRequestId handle with
    | .ok value => pure value
    | .error error => return .error error
  match ← handle.service.requestCancelActivityExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
      identity := handle.clientIdentity
      request_id := requestId
      reason
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.activity error))

def terminate
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation) (reason : String := "") :
    IO (Except Error Unit) := do
  let requestId ← match ← controlRequestId handle with
    | .ok value => pure value
    | .error error => return .error error
  match ← handle.service.terminateActivityExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
      identity := handle.clientIdentity
      request_id := requestId
      reason
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.activity error))

def delete
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation) : IO (Except Error Unit) := do
  match ← handle.service.deleteActivityExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.activity error))

private def resourceId (handle : StandaloneActivityHandle Output) : String :=
  "activity:" ++ handle.identity.activityId

private def validateReason (reason : String) : Except Error Unit := do
  unless reason.isEmpty || Temporal.Identifiers.isSafeNonBlank reason do
    throw (.invalidActivityOptions "Activity mutation reason is invalid")

private def validateJitter (jitter : Option Duration) : Except Error Unit :=
  activityOptionValidation "invalid Activity jitter" <|
    WorkflowOptions.validateDuration .activityStartDelay jitter

private def mutationRequestId
    (handle : StandaloneActivityHandle Output) : IO (Except Error String) :=
  Client.nextRequestIdFrom handle.requestIds

/-- Pause the exact standalone Activity run with one generated idempotency key. -/
def pause
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation) (reason : String := "") :
    IO (Except Error Unit) := do
  match validateReason reason with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← mutationRequestId handle with
    | .ok value => pure value
    | .error error => return .error error
  match ← handle.service.pauseActivityExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
      identity := handle.clientIdentity
      reason
      resource_id := resourceId handle
      request_id := requestId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.activity error))

/-- Unpause the exact standalone Activity run with optional retry jitter. -/
def unpause
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation)
    (options : StandaloneActivityUnpauseOptions := {}) :
    IO (Except Error Unit) := do
  match validateReason options.reason with
  | .error error => return .error error
  | .ok () => pure ()
  match validateJitter options.jitter with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← mutationRequestId handle with
    | .ok value => pure value
    | .error error => return .error error
  match ← handle.service.unpauseActivityExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
      identity := handle.clientIdentity
      reason := options.reason
      jitter := options.jitter
      resource_id := resourceId handle
      request_id := requestId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.activity error))

/-- Reset attempts and timeouts for the exact standalone Activity run. -/
def reset
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation)
    (options : StandaloneActivityResetOptions := {}) :
    IO (Except Error Unit) := do
  match validateJitter options.jitter with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← mutationRequestId handle with
    | .ok value => pure value
    | .error error => return .error error
  match ← handle.service.resetActivityExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
      identity := handle.clientIdentity
      keep_paused := options.keepPaused
      jitter := options.jitter
      restore_original_options := options.restoreOriginalOptions
      resource_id := resourceId handle
      request_id := requestId
      reset_heartbeat := options.resetHeartbeat
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.activity error))

private def validateOptionsUpdate
    (options : ActivityExecutionOptions)
    (fields : Array ActivityExecutionOptionsField) : Except Error Unit := do
  if fields.isEmpty then
    throw (.invalidActivityOptions "Activity options update has no fields")
  let mut seen : Array ActivityExecutionOptionsField := #[]
  for field in fields do
    if seen.contains field then
      throw (.invalidActivityOptions
        s!"duplicate Activity options field: {repr field}")
    seen := seen.push field
    match field with
    | .taskQueue =>
        let some taskQueue := options.task_queue
          | throw (.invalidActivityOptions "selected Task Queue is absent")
        match Config.validateField .taskQueue taskQueue.name with
        | .ok () => pure ()
        | .error _ =>
            throw (.invalidActivityOptions "selected Task Queue is invalid")
    | .scheduleToCloseTimeout =>
        activityOptionValidation "invalid Activity schedule-to-close timeout" <|
          WorkflowOptions.validateDuration .activityScheduleToCloseTimeout
            options.schedule_to_close_timeout
    | .scheduleToStartTimeout =>
        activityOptionValidation "invalid Activity schedule-to-start timeout" <|
          WorkflowOptions.validateDuration .activityScheduleToStartTimeout
            options.schedule_to_start_timeout
    | .startToCloseTimeout =>
        activityOptionValidation "invalid Activity start-to-close timeout" <|
          WorkflowOptions.validateDuration .activityStartToCloseTimeout
            options.start_to_close_timeout
    | .heartbeatTimeout =>
        activityOptionValidation "invalid Activity heartbeat timeout" <|
          WorkflowOptions.validateDuration .activityHeartbeatTimeout
            options.heartbeat_timeout
    | .retryPolicy =>
        activityOptionValidation "invalid Activity retry policy" <|
          WorkflowOptions.validateRetryPolicy options.retry_policy
    | .priority =>
        activityOptionValidation "invalid Activity priority" <|
          WorkflowOptions.validatePriority options.priority
    | .startDelay =>
        activityOptionValidation "invalid Activity start delay" <|
          WorkflowOptions.validateDuration .activityStartDelay options.start_delay

/-- Update or restore mutable options on the exact standalone Activity run. -/
def updateExecutionOptions
    (handle : StandaloneActivityHandle Output)
    (cancellation : Grpc.Cancellation)
    (update : ActivityExecutionOptionsUpdate) :
    IO (Except Error UpdateActivityExecutionOptionsResponse) := do
  let (activityOptions, updateMask, restoreOriginal) ← match update with
    | .restoreOriginal => pure (none, none, true)
    | .set options fields =>
        match validateOptionsUpdate options fields with
        | .error error => return .error error
        | .ok () => pure ()
        pure (some options, some { paths := fields.map (·.wirePath) }, false)
  let requestId ← match ← mutationRequestId handle with
    | .ok value => pure value
    | .error error => return .error error
  match ← handle.service.updateActivityExecutionOptions cancellation {
      «namespace» := handle.identity.temporalNamespace
      activity_id := handle.identity.activityId
      run_id := handle.identity.runId
      identity := handle.clientIdentity
      activity_options := activityOptions
      update_mask := updateMask
      restore_original := restoreOriginal
      resource_id := resourceId handle
      request_id := requestId
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.activity error))

end StandaloneActivityHandle

namespace StandaloneNexusOperationHandle

def describe
    (handle : StandaloneNexusOperationHandle Output)
    (cancellation : Grpc.Cancellation)
    (includeInput := false) (includeOutcome := false)
    (longPollToken : ByteArray := ByteArray.empty) :
    IO (Except Error NexusOperationExecutionDescription) := do
  match ← handle.service.describeNexusOperationExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      operation_id := handle.identity.operationId
      run_id := handle.identity.runId
      include_input := includeInput
      include_outcome := includeOutcome
      long_poll_token := longPollToken
    } with
  | .error error => pure (.error (.nexusOperation error))
  | .ok response =>
      if response.run_id != handle.identity.runId ||
          !response.info.any (fun info =>
            info.operation_id == handle.identity.operationId &&
              info.run_id == handle.identity.runId) then
        pure (.error .invalidNexusOperationOutcome)
      else pure (.ok response)

/-- Poll the exact operation run through terminal closure and decode its outcome. -/
def result
    (handle : StandaloneNexusOperationHandle Output)
    (cancellation : Grpc.Cancellation)
    (failureLimits : Temporal.Failure.Limits := Temporal.Failure.defaultLimits) :
    IO (Except Error (StandaloneNexusOperationOutcome Output)) := do
  match ← handle.service.pollNexusOperationExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      operation_id := handle.identity.operationId
      run_id := handle.identity.runId
      wait_stage := .NEXUS_OPERATION_WAIT_STAGE_CLOSED
    } with
  | .error error => pure (.error (.nexusOperation error))
  | .ok response =>
      if response.run_id != handle.identity.runId ||
          response.wait_stage != .NEXUS_OPERATION_WAIT_STAGE_CLOSED then
        return .error .invalidNexusOperationOutcome
      match response.outcome with
      | some (.result payload) =>
          match handle.converter.decode { payloads := #[payload] } with
          | .ok output => pure (.ok (.completed output))
          | .error error => pure (.error (.payloadCodec error))
      | some (.failure wire) =>
          match Temporal.Failure.fromWire wire failureLimits with
          | .ok failure => pure (.ok (.failed failure))
          | .error error => pure (.error (.nexusOperationFailureDecoding error))
      | none => pure (.error .invalidNexusOperationOutcome)

private def validateReason (reason : String) : Except Error Unit := do
  unless reason.isEmpty || Temporal.Identifiers.isSafeNonBlank reason do
    throw (.invalidNexusOperationOptions "Nexus operation control reason is invalid")

private def controlRequestId
    (handle : StandaloneNexusOperationHandle Output) : IO (Except Error String) :=
  Client.nextRequestIdFrom handle.requestIds

def requestCancel
    (handle : StandaloneNexusOperationHandle Output)
    (cancellation : Grpc.Cancellation) (reason : String := "") :
    IO (Except Error Unit) := do
  match validateReason reason with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← controlRequestId handle with
    | .ok value => pure value
    | .error error => return .error error
  match ← handle.service.requestCancelNexusOperationExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      operation_id := handle.identity.operationId
      run_id := handle.identity.runId
      identity := handle.clientIdentity
      request_id := requestId
      reason
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.nexusOperation error))

def terminate
    (handle : StandaloneNexusOperationHandle Output)
    (cancellation : Grpc.Cancellation) (reason : String := "") :
    IO (Except Error Unit) := do
  match validateReason reason with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← controlRequestId handle with
    | .ok value => pure value
    | .error error => return .error error
  match ← handle.service.terminateNexusOperationExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      operation_id := handle.identity.operationId
      run_id := handle.identity.runId
      identity := handle.clientIdentity
      request_id := requestId
      reason
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.nexusOperation error))

def delete
    (handle : StandaloneNexusOperationHandle Output)
    (cancellation : Grpc.Cancellation) : IO (Except Error Unit) := do
  match ← handle.service.deleteNexusOperationExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      operation_id := handle.identity.operationId
      run_id := handle.identity.runId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.nexusOperation error))

end StandaloneNexusOperationHandle

namespace BatchOperationHandle

def describe
    (handle : BatchOperationHandle)
    (cancellation : Grpc.Cancellation) :
    IO (Except Error BatchOperationDescription) := do
  match ← handle.service.describeBatchOperation cancellation {
      «namespace» := handle.temporalNamespace
      job_id := handle.jobId
    } with
  | .ok response =>
      if response.job_id == handle.jobId then pure (.ok response)
      else pure (.error .invalidBatchOperationDescription)
  | .error error => pure (.error (.batchOperation error))

def stop
    (handle : BatchOperationHandle)
    (cancellation : Grpc.Cancellation) (reason : String) :
    IO (Except Error Unit) := do
  unless Temporal.Identifiers.isSafeNonBlank reason do
    return .error (.invalidBatchOperationOptions "Batch stop reason is invalid")
  match ← handle.service.stopBatchOperation cancellation {
      «namespace» := handle.temporalNamespace
      job_id := handle.jobId
      reason
      identity := handle.clientIdentity
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.batchOperation error))

end BatchOperationHandle

namespace WorkflowRuleHandle

def describe
    (handle : WorkflowRuleHandle) (cancellation : Grpc.Cancellation) :
    IO (Except Error WorkflowRule) := do
  match ← handle.service.describeWorkflowRule cancellation {
      «namespace» := handle.temporalNamespace
      rule_id := handle.ruleId
    } with
  | .error error => pure (.error (.workflowRule error))
  | .ok response =>
      let some rule := response.rule
        | return .error .invalidWorkflowRuleDescription
      if rule.spec.any (·.id == handle.ruleId) then pure (.ok rule)
      else pure (.error .invalidWorkflowRuleDescription)

def delete
    (handle : WorkflowRuleHandle) (cancellation : Grpc.Cancellation) :
    IO (Except Error Unit) := do
  match ← handle.service.deleteWorkflowRule cancellation {
      «namespace» := handle.temporalNamespace
      rule_id := handle.ruleId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.workflowRule error))

def trigger
    (handle : WorkflowRuleHandle) (cancellation : Grpc.Cancellation)
    (execution : WorkflowExecution) : IO (Except Error Bool) := do
  unless Temporal.Identifiers.isSafeNonBlank execution.workflow_id do
    return .error (.invalidWorkflowRuleOptions "Workflow execution is invalid")
  match ← handle.service.triggerWorkflowRule cancellation {
      «namespace» := handle.temporalNamespace
      execution := some execution
      identity := handle.clientIdentity
      rule := some (.id handle.ruleId)
    } with
  | .ok response => pure (.ok response.applied)
  | .error error => pure (.error (.workflowRule error))

end WorkflowRuleHandle

namespace Client

/-- Immutable namespace ID retained by a production-probed Client. Trusted
fake-service Clients deliberately return `none`. -/
def namespaceIdentity? (client : Client) : Option String :=
  client.pinnedNamespaceIdentity

/--
Prepare one typed ordinary Workflow Start without issuing an RPC. Defaults,
request identity, and input conversion are frozen exactly once in the retained
request.
-/
def prepareWorkflowStart
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (input : Input)
    (options : WorkflowOptions) :
    IO (Except Error (PreparedWorkflowStart Input Result)) := do
  if client.config.externalStorage.isSome then
    return .error .preparedStartExternalStorageUnsupported
  let taskQueue ← match client.validateStart workflow options with
    | .ok value => pure value
    | .error error => return .error error
  let requestId ← match ← client.nextRequestId with
    | .ok value => pure value
    | .error error => return .error error
  let request ← match
      client.startRequest workflow options taskQueue requestId input with
    | .ok request => pure request
    | .error error => return .error error
  let validationScope := trustedScope client.service client.config.temporalNamespace
  match Temporal.ExactStart.validateOrdinaryRequest validationScope request with
  | .error error => pure (.error (.exactStart error))
  | .ok () => pure (.ok (.mk request input workflow))

private def restoredRequestShape
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (request : StartRequest) : Except Error Unit := do
  unless request.«namespace» == client.config.temporalNamespace do
    throw .preparedStartNamespaceMismatch
  unless request.workflow_type.any (·.name == workflow.name) do
    throw .preparedStartWorkflowTypeMismatch
  unless Temporal.Identifiers.isSafeNonBlank request.identity do
    throw (.exactStart .invalidStartResponse)
  let some queue := request.task_queue
    | throw (.exactStart .invalidStartResponse)
  unless Temporal.Identifiers.isSafeNonBlank queue.name &&
      queue.kind == Temporal.Proto.taskQueueKindNormal &&
      queue.normal_name.isEmpty do
    throw (.exactStart .invalidStartResponse)
  unless request.workflow_execution_timeout.isSome &&
      request.workflow_run_timeout.isSome &&
      request.workflow_task_timeout.isSome &&
      request.header.isSome &&
      (request.cron_schedule.isEmpty == request.workflow_start_delay.isSome) do
    throw (.exactStart .invalidStartResponse)
  let validationScope := trustedScope client.service client.config.temporalNamespace
  Temporal.ExactStart.validateOrdinaryRequest validationScope request
    |>.mapError Error.exactStart

/--
Restore one canonical prepared Start from bounded durable bytes. Decoding is
followed by deterministic re-encoding, request-shape validation, and typed
input decoding before a replay capability is returned.
-/
def restoreWorkflowStart
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (encoded : ByteArray)
    (maximumBytes : Nat) :
    Except Error (PreparedWorkflowStart Input Result) := do
  if encoded.size > maximumBytes then
    throw (.preparedStartTooLarge maximumBytes encoded.size)
  if client.config.externalStorage.isSome then
    throw .preparedStartExternalStorageUnsupported
  Config.validateField .workflowType workflow.name
  let request ←
    _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.decode
        encoded
      |>.mapError fun _ => Error.preparedStartMalformed
  let canonical ←
    Temporal.WorkflowClient.encodeStartRequest request
      |>.mapError fun _ => Error.preparedStartEncoding
  unless canonical == encoded do
    throw .preparedStartNoncanonical
  restoredRequestShape client workflow request
  let some payloads := request.input
    | throw .preparedStartInputMissing
  let input ← workflow.inputConverter.decode payloads
    |>.mapError Error.payloadCodec
  pure (.mk request input workflow)

private def handleFromPreparedChain
    (client : Client)
    (prepared : PreparedWorkflowStart Input Result)
    (chain : Temporal.ExactStart.WorkflowChain) :
    Except Error (Temporal.WorkflowHandle.Handle Result) := do
  let identity ← Temporal.WorkflowHandle.Identity.ofExecution
    client.config.temporalNamespace chain.current
    |>.mapError Error.handle
  Temporal.WorkflowHandle.Handle.ofServiceForChainWithConverter
      client.service identity chain.firstRunId
      prepared.workflow.resultConverter client.config.identity
    |>.mapError Error.handle

/-- Submit the exact request retained by a prepared Start. -/
def startPreparedWorkflow
    (client : Client)
    (prepared : PreparedWorkflowStart Input Result) :
    IO (Except Error (PreparedStartResult Result)) := do
  if client.config.externalStorage.isSome then
    return .error .preparedStartExternalStorageUnsupported
  match restoredRequestShape client prepared.workflow prepared.request with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.startOwner prepared.request with
  | .error error => pure (.error (.exactStart error))
  | .ok (.uncertain _) => pure (.ok .uncertain)
  | .ok (.confirmed chain) =>
      match handleFromPreparedChain client prepared chain with
      | .ok handle => pure (.ok (.confirmed handle))
      | .error error => pure (.error error)

/-- Replay and reconcile the exact request retained by a prepared Start. -/
def replayPreparedWorkflowStart
    (client : Client)
    (prepared : PreparedWorkflowStart Input Result) :
    IO (Except Error (PreparedReplayResult Result)) := do
  if client.config.externalStorage.isSome then
    return .error .preparedStartExternalStorageUnsupported
  match restoredRequestShape client prepared.workflow prepared.request with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.replayStart prepared.request with
  | .absent => pure (.ok .notRecoverableNow)
  | .unresolved error => pure (.error (.exactStart error))
  | .confirmed chain =>
      match handleFromPreparedChain client prepared chain with
      | .ok handle => pure (.ok (.confirmed handle))
      | .error error => pure (.error error)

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
  let request ← match
      client.startRequest workflow options taskQueue requestId input with
    | .ok request => pure request
    | .error error => return .error error
  match ← client.startOwner request with
  | .error error => pure (.error (.exactStart error))
  | .ok (.uncertain retained) =>
      let replayState ← IO.mkRef WorkflowStartReplayState.available
      pure (.ok (.uncertain {
        request := retained
        replayStart := client.replayStart retained
        replayState
        service := client.service
        temporalNamespace := client.config.temporalNamespace
        clientIdentity := client.config.identity
        resultConverter := workflow.resultConverter
      }))
  | .ok (.confirmed chain) =>
      match Temporal.WorkflowHandle.Identity.ofExecution
          client.config.temporalNamespace chain.current with
      | .error error => pure (.error (.handle error))
      | .ok identity =>
          match Temporal.WorkflowHandle.Handle.ofServiceForChainWithConverter
              client.service identity chain.firstRunId workflow.resultConverter
              client.config.identity with
          | .error error => pure (.error (.handle error))
          | .ok handle => pure (.ok (.confirmed handle))

private def consumeEagerStartOutcome
    (handoff : EagerWorkflowTaskHandoff)
    (observed : IO.Ref (Bool × Option Link))
    (outcome : Temporal.WorkflowClient.StartOutcome) :
    IO (Except ClientError Temporal.WorkflowClient.StartOutcome) := do
  let some task := outcome.eagerWorkflowTask
    | let (transferred, priorLink) ← observed.get
      observed.set (transferred, outcome.link.or priorLink)
      return .ok outcome
  if task.task_token.isEmpty then
    return .error (.eagerTaskHandoff
      "eager Start returned a Workflow Task without a task token")
  if !(task.workflow_execution.any fun execution =>
        execution.workflow_id == outcome.workflowId &&
          execution.run_id == outcome.runId) then
    let detail := "eager Start returned a Workflow Task for another execution"
    let contained ← try handoff.contain task detail catch exception =>
      pure (.error s!"eager Workflow Task containment threw: {exception}")
    match contained with
    | .ok () =>
        return .error (.eagerTaskHandoff detail)
    | .error containment =>
        return .error (.eagerTaskHandoff
          s!"{detail}; containment was rejected: {containment}")
  let accepted : Except String Unit ← try
    handoff.accept task
  catch exception =>
    pure (.error s!"eager Workflow Task acceptance threw: {exception}")
  match accepted with
  | .ok () =>
      let (_, priorLink) ← observed.get
      observed.set (true, outcome.link.or priorLink)
      pure (.ok { outcome with eagerWorkflowTask := none })
  | .error detail =>
      let contained : Except String Unit ← try
        handoff.contain task detail
      catch exception =>
        pure (.error s!"eager Workflow Task containment threw: {exception}")
      match contained with
      | .ok () =>
          let (_, priorLink) ← observed.get
          observed.set (true, outcome.link.or priorLink)
          pure (.ok { outcome with eagerWorkflowTask := none })
      | .error containment =>
          pure (.error (.eagerTaskHandoff
            s!"eager Workflow Task handoff failed and containment was rejected: {containment}"))

private def eagerServiceDecorator
    (handoff : EagerWorkflowTaskHandoff)
    (observed : IO.Ref (Bool × Option Link)) : Service → Service :=
  fun service =>
    let consume := fun request => do
      match ← service.start request with
      | .error error => pure (.error error)
      | .ok outcome => consumeEagerStartOutcome handoff observed outcome
    { service with
      start := consume
      startWithCancellation := fun _ request => consume request
    }

private def eagerStartResult
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (observed : IO.Ref (Bool × Option Link))
    (ownership : Temporal.ExactStart.StartOwnership) :
    IO (Except Error (EagerStartResult Result)) := do
  match ownership with
  | .uncertain retained => pure (.ok (.uncertain retained))
  | .confirmed chain =>
      let identity ← match Temporal.WorkflowHandle.Identity.ofExecution
          client.config.temporalNamespace chain.current with
        | .ok identity => pure identity
        | .error error => return .error (.handle error)
      let handle ← match
          Temporal.WorkflowHandle.Handle.ofServiceForChainWithConverter
            client.service identity chain.firstRunId workflow.resultConverter
            client.config.identity with
        | .ok handle => pure handle
        | .error error => return .error (.handle error)
      let (taskTransferred, link) ← observed.get
      pure (.ok (.confirmed { handle, taskTransferred, link }))

/--
Start a Workflow with eager execution requested only after a compatible
handoff capability is supplied. Any returned Workflow Task is synchronously
transferred or contained before exact Start ownership can be published.
-/
def startWorkflowEager
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (input : Input)
    (options : WorkflowOptions)
    (handoff : EagerWorkflowTaskHandoff) :
    IO (Except Error (EagerStartResult Result)) := do
  let taskQueue ← match client.validateStart workflow options with
    | .ok value => pure value
    | .error error => return .error error
  unless handoff.temporalNamespace == client.config.temporalNamespace &&
      handoff.taskQueue == taskQueue do
    return .error (.exactStart .invalidStartResponse)
  let requestId ← match ← client.nextRequestId with
    | .ok value => pure value
    | .error error => return .error error
  let request ← match client.startRequest workflow options taskQueue requestId input true with
    | .ok request => pure request
    | .error error => return .error error
  let observed ← IO.mkRef (false, none)
  match ← client.eagerStartOwner .plain
      (eagerServiceDecorator handoff observed) request with
  | .error error => pure (.error (.exactStart error))
  | .ok ownership => eagerStartResult client workflow observed ownership

/-- Replay the exact immutable request retained by an uncertain eager Start. -/
def replayWorkflowEager
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (request : StartRequest)
    (handoff : EagerWorkflowTaskHandoff) :
    IO (Except Error (EagerStartResult Result)) := do
  unless request.request_eager_execution &&
      request.«namespace» == client.config.temporalNamespace &&
      handoff.temporalNamespace == client.config.temporalNamespace &&
      request.workflow_type.any (·.name == workflow.name) &&
      request.task_queue.any (·.name == handoff.taskQueue) do
    return .error (.exactStart .invalidStartResponse)
  let observed ← IO.mkRef (false, none)
  match ← client.eagerStartOwner .replay
      (eagerServiceDecorator handoff observed) request with
  | .error error => pure (.error (.exactStart error))
  | .ok ownership => eagerStartResult client workflow observed ownership

/--
Atomically signal an existing Workflow or start and signal a new one. Exactly
one canonical RPC is issued. The returned handle targets the acknowledged run
exactly, avoiding a Workflow-ID reuse race when `ALLOW_DUPLICATE` later starts
another chain.

If the transport may have failed after server admission, the operation returns
`uncertain` with the frozen canonical request as reconciliation evidence; no
separate Start or Signal fallback is attempted. Signal-With-Start request-ID
de-duplication is scoped to the current execution, so callers must not treat a
delayed replay after closure or Workflow-ID reuse as exactly-once.
-/
def signalWithStartWorkflowTyped
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (workflowInput : Input)
    (signal : Temporal.WorkflowHandle.SignalDefinition SignalInput)
    (signalInput : SignalInput)
    (options : SignalWithStartOptions) :
    IO (Except Error (SignalWithStartResult Result)) := do
  let taskQueue ← match client.validateSignalWithStart
      workflow signal.name options with
    | .ok value => pure value
    | .error error => return .error error
  let requestId ← match ← client.nextRequestId with
    | .ok value => pure value
    | .error error => return .error error
  let request ← match client.signalWithStartRequest workflow options taskQueue
      requestId workflowInput signalInput signal with
    | .ok request => pure request
    | .error error => return .error error
  let attempted : Except ClientError Temporal.WorkflowClient.SignalWithStartOutcome ←
    try
      client.service.signalWithStart request
    catch _ =>
      pure (.error (.transport .actionFailed))
  match attempted with
  | .error error =>
      if signalWithStartMayHaveCommitted error then
        pure (.ok (.uncertain request))
      else
        pure (.error (.signalWithStart error))
  | .ok outcome =>
      if outcome.workflowId != options.workflowId ||
          (outcome.disposition == .freshlyStarted &&
            !outcome.firstExecutionRunId.isEmpty &&
            outcome.firstExecutionRunId != outcome.runId) then
        return .ok (.uncertain request)
      let identity ← match Temporal.WorkflowHandle.Identity.ofExecution
          client.config.temporalNamespace outcome.execution with
        | .ok identity => pure identity
        | .error _ => return .ok (.uncertain request)
      let handle := Temporal.WorkflowHandle.Handle.ofServiceWithConverter
        client.service identity workflow.resultConverter client.config.identity
      pure (.ok (.confirmed {
        handle
        disposition := outcome.disposition
        firstExecutionRunId := outcome.firstExecutionRunId
        signalLink := outcome.signalLink
      }))

def signalWithStartWorkflow
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (workflowInput : Input)
    (signalName : String)
    (signalInput : SignalInput)
    (signalCodec : Temporal.Payloads.Codec SignalInput)
    (options : SignalWithStartOptions) :
    IO (Except Error (SignalWithStartResult Result)) :=
  client.signalWithStartWorkflowTyped workflow workflowInput
    { name := signalName, inputCodec := signalCodec } signalInput options

/--
Atomically start a Workflow (or apply the selected running-ID policy) and
admit one typed Workflow Update through exactly one `ExecuteMultiOperation`
RPC. The Start request ID is generated once; both caller-owned Update IDs and
the complete canonical request remain unchanged for the logical operation.

A confirmed result contains two capabilities pinned to the same exact run. A
valid earlier-stage response returns those capabilities as `pending`, while a
typed-refinement or terminal-decoding failure retains the raw committed
outcome and every capability already built. Transport or malformed-response
ambiguity retains its cause beside the frozen compound request. The operation
never falls back to separate Start and Update calls and never automatically
replays across a possible Workflow lifecycle boundary.
-/
def startUpdateWithStartWorkflow
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (workflow : WorkflowDefinition Input WorkflowResult)
    (workflowInput : Input)
    (update : Temporal.WorkflowHandle.UpdateDefinition UpdateInput UpdateResult)
    (updateInput : UpdateInput)
    (updateOptions : Temporal.WorkflowHandle.UpdateOptions)
    (options : UpdateWithStartOptions)
    (waitFor : UpdateWithStartWaitStage := .accepted) :
    IO (Except Error
      (UpdateWithStartResult WorkflowResult UpdateResult)) := do
  let taskQueue ← match client.validateUpdateWithStart workflow update
      updateOptions options with
    | .ok taskQueue => pure taskQueue
    | .error error => return .error error
  let startRequestId ← match ← client.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  let request ← match client.updateWithStartRequest workflow workflowInput update
      updateInput updateOptions options taskQueue startRequestId waitFor with
    | .ok request => pure request
    | .error error => return .error error
  let attempted : Except UpdateWithStartError
      Temporal.WorkflowClient.UpdateWithStartOutcome ← try
    client.service.executeUpdateWithStart cancellation request
  catch _ =>
    pure (.error (.update (.client (.transport .actionFailed))))
  match attempted with
  | .error error =>
      if error.mayHaveCommitted then
        pure (.ok (.uncertain { request, error }))
      else
        pure (.error (.updateWithStart error))
  | .ok outcome =>
      let identity ← match Temporal.WorkflowHandle.Identity.ofExecution
          client.config.temporalNamespace outcome.start.execution with
        | .ok identity => pure identity
        | .error error => return .ok (.committedUnrefined {
            request
            outcome
            error
          })
      let workflowHandle := Temporal.WorkflowHandle.Handle.ofServiceWithConverter
        client.service identity workflow.resultConverter client.config.identity
      let updateHandle ← match
          workflowHandle.updateHandleFromObservation update updateOptions
            outcome.update with
        | .ok handle => pure handle
        | .error error => return .ok (.committedUnrefined {
            request
            outcome
            workflowHandle := some workflowHandle
            error
          })
      let startedUpdate ← match
          workflowHandle.startedUpdateFromObservation update updateOptions
            outcome.update with
        | .ok started => pure started
        | .error error => return .ok (.committedUnrefined {
            request
            outcome
            workflowHandle := some workflowHandle
            updateHandle := some updateHandle
            error
          })
      let confirmation :
          UpdateWithStartConfirmation WorkflowResult UpdateResult := {
        workflowHandle
        update := startedUpdate
        disposition := outcome.start.disposition
        status := outcome.start.status
        firstExecutionRunId := outcome.start.firstExecutionRunId
        startLink := outcome.startLink
        updateLink := outcome.updateLink
      }
      let reachedRequestedStage : Bool := match waitFor with
        | .accepted =>
            outcome.update.stage == .accepted ||
              outcome.update.stage == .completed
        | .completed => outcome.update.stage == .completed
      if reachedRequestedStage then
        pure (.ok (.confirmed confirmation))
      else
        pure (.ok (.pending { request, outcome, confirmation }))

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

/-- Obtain an existing-run handle using a fallible payload-codec pipeline. -/
def getWorkflowHandleWithConverter
    (client : Client)
    (workflowId runId : String)
    (resultConverter : Temporal.PayloadCodec.DataConverter Result) :
    Except Error (Temporal.WorkflowHandle.Handle Result) := do
  let identity ← match Temporal.WorkflowHandle.Identity.create
      client.config.temporalNamespace workflowId runId with
    | .ok identity => pure identity
    | .error error => throw (.handle error)
  pure <| Temporal.WorkflowHandle.Handle.ofServiceWithConverter
    client.service identity resultConverter client.config.identity

/--
Recover a typed current-chain handle from already-persisted exact run and
first-run evidence. No RPC is issued; every later handle RPC uses this Client's
namespace-pinned service scope.
-/
def getWorkflowHandleForChainWithConverter
    (client : Client)
    (workflowId currentRunId firstRunId : String)
    (resultConverter : Temporal.PayloadCodec.DataConverter Result) :
    Except Error (Temporal.WorkflowHandle.Handle Result) := do
  let identity ← Temporal.WorkflowHandle.Identity.create
      client.config.temporalNamespace workflowId currentRunId
    |>.mapError Error.handle
  Temporal.WorkflowHandle.Handle.ofServiceForChainWithConverter
      client.service identity firstRunId resultConverter client.config.identity
    |>.mapError Error.handle

/-- Recover a chain handle using the result converter of a typed definition. -/
def getWorkflowHandleForChain
    (client : Client)
    (workflowId currentRunId firstRunId : String)
    (workflow : WorkflowDefinition Input Result) :
    Except Error (Temporal.WorkflowHandle.Handle Result) :=
  client.getWorkflowHandleForChainWithConverter workflowId currentRunId
    firstRunId workflow.resultConverter

private def currentWorkflowDescription
    (client : Client) (workflowId : String) :
    IO (Except Error Temporal.WorkflowClient.Description) := do
  match Config.validateField .workflowId workflowId with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.service.describeDetailed {
      «namespace» := client.config.temporalNamespace
      execution := some { workflow_id := workflowId }
    } with
  | .ok description => pure (.ok description)
  | .error error => pure (.error (.handle (.client error)))

/--
Resolve the server-selected current run for a Workflow ID and acquire a typed
chain handle. One validated Describe RPC anchors result and History traversal
to the returned exact run; lifecycle calls retain current-run routing and the
returned immutable first-run mutation fence.
-/
def getCurrentWorkflowHandle
    (client : Client)
    (workflowId : String)
    (resultCodec : Temporal.Payloads.Codec Result) :
    IO (Except Error (Temporal.WorkflowHandle.Handle Result)) := do
  let description ← match ← client.currentWorkflowDescription workflowId with
    | .ok description => pure description
    | .error error => return .error error
  let identity ← match Temporal.WorkflowHandle.Identity.ofExecution
      client.config.temporalNamespace description.execution with
    | .ok identity => pure identity
    | .error error => return .error (.handle error)
  match Temporal.WorkflowHandle.Handle.ofServiceForChain
      client.service identity description.firstRunId resultCodec
      client.config.identity with
  | .ok handle => pure (.ok handle)
  | .error error => pure (.error (.handle error))

/-- Acquire a current-chain handle using a fallible payload-codec pipeline. -/
def getCurrentWorkflowHandleWithConverter
    (client : Client)
    (workflowId : String)
    (resultConverter : Temporal.PayloadCodec.DataConverter Result) :
    IO (Except Error (Temporal.WorkflowHandle.Handle Result)) := do
  let description ← match ← client.currentWorkflowDescription workflowId with
    | .ok description => pure description
    | .error error => return .error error
  let identity ← match Temporal.WorkflowHandle.Identity.ofExecution
      client.config.temporalNamespace description.execution with
    | .ok identity => pure identity
    | .error error => return .error (.handle error)
  match Temporal.WorkflowHandle.Handle.ofServiceForChainWithConverter
      client.service identity description.firstRunId resultConverter
      client.config.identity with
  | .ok handle => pure (.ok handle)
  | .error error => pure (.error (.handle error))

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
    (cancellation : Grpc.Cancellation)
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
    (cancellation : Grpc.Cancellation)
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
    (cancellation : Grpc.Cancellation)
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
List one page from a namespace's archived Workflow visibility store. Page
tokens are opaque and must be returned unchanged to the Temporal service.
-/
def listArchivedWorkflowExecutionsPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkflowListPageOptions := {})
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error ListArchivedWorkflowExecutionsResponse) := do
  let pageSize ← match visibilityPageSize options.pageSize with
    | .ok pageSize => pure pageSize
    | .error error => return .error error
  match ← client.service.listArchivedWorkflowExecutions cancellation {
      «namespace» := client.config.temporalNamespace
      page_size := pageSize
      next_page_token := nextPageToken
      query := options.query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.visibility error))

private partial def collectArchivedWorkflowExecutionPages
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkflowListOptions) (nextPageToken : ByteArray)
    (pagesFetched : Nat) (accumulated : Array WorkflowExecutionInfo) :
    IO (Except Error (Array WorkflowExecutionInfo)) := do
  let response ← match ← client.listArchivedWorkflowExecutionsPage cancellation {
      query := options.query, pageSize := options.pageSize
    } nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.executions
  if response.next_page_token.isEmpty then pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.visibilityPageLimitExceeded options.maximumPages))
  else
    collectArchivedWorkflowExecutionPages client cancellation options
      response.next_page_token (pagesFetched + 1) accumulated

/--
Collect archived Workflow executions matching a visibility query. Archived
visibility is a distinct service surface from the active visibility store. At
most `maximumPages` RPCs are issued.
-/
def listArchivedWorkflowExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkflowListOptions := {}) :
    IO (Except Error (Array WorkflowExecutionInfo)) := do
  if options.maximumPages == 0 then
    return .error (.invalidVisibilityPageLimit options.maximumPages)
  match visibilityPageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ =>
      collectArchivedWorkflowExecutionPages client cancellation options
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
    (cancellation : Grpc.Cancellation)
    (query : String := "") :
    IO (Except Error CountWorkflowExecutionsResponse) := do
  match ← client.service.countWorkflowExecutions cancellation {
      «namespace» := client.config.temporalNamespace
      query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.visibility error))

private def activityPageSize (pageSize : Nat) : Except Error Int32 := do
  if maximumWorkflowListPageSize < pageSize then
    throw (.invalidActivityPageSize pageSize)
  pure (Int32.ofInt (Int.ofNat pageSize))

/-- Fetch one canonical standalone Activity visibility page. -/
def listActivityExecutionsPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : ActivityListPageOptions := {})
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error ListActivityExecutionsResponse) := do
  let pageSize ← match activityPageSize options.pageSize with
    | .ok value => pure value
    | .error error => return .error error
  match ← client.service.listActivityExecutions cancellation {
      «namespace» := client.config.temporalNamespace
      page_size := pageSize
      next_page_token := nextPageToken
      query := options.query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.activity error))

private partial def collectActivityExecutionPages
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : ActivityListOptions) (nextPageToken : ByteArray)
    (pagesFetched : Nat)
    (accumulated : Array
      _root_.temporal.api.activity.v1.ActivityExecutionListInfo) :
    IO (Except Error (Array
      _root_.temporal.api.activity.v1.ActivityExecutionListInfo)) := do
  let response ← match ← client.listActivityExecutionsPage cancellation
      { query := options.query, pageSize := options.pageSize } nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.executions
  if response.next_page_token.isEmpty then pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.activityPageLimitExceeded options.maximumPages))
  else
    collectActivityExecutionPages client cancellation options
      response.next_page_token (pagesFetched + 1) accumulated

/-- Collect a bounded standalone Activity visibility listing. -/
def listActivityExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : ActivityListOptions := {}) :
    IO (Except Error (Array
      _root_.temporal.api.activity.v1.ActivityExecutionListInfo)) := do
  if options.maximumPages == 0 then
    return .error (.invalidActivityPageLimit options.maximumPages)
  match activityPageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ =>
      collectActivityExecutionPages client cancellation options
        ByteArray.empty 0 #[]

/-- Count standalone Activities matching one visibility query. -/
def countActivityExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (query : String := "") : IO (Except Error CountActivityExecutionsResponse) := do
  match ← client.service.countActivityExecutions cancellation {
      «namespace» := client.config.temporalNamespace
      query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.activity error))

private def nexusOperationPageSize (pageSize : Nat) : Except Error Int32 := do
  if maximumWorkflowListPageSize < pageSize then
    throw (.invalidNexusOperationPageSize pageSize)
  pure (Int32.ofInt (Int.ofNat pageSize))

/-- Fetch one canonical Nexus operation visibility page. -/
def listNexusOperationExecutionsPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : NexusOperationListPageOptions := {})
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error ListNexusOperationExecutionsResponse) := do
  let pageSize ← match nexusOperationPageSize options.pageSize with
    | .ok value => pure value
    | .error error => return .error error
  match ← client.service.listNexusOperationExecutions cancellation {
      «namespace» := client.config.temporalNamespace
      page_size := pageSize
      next_page_token := nextPageToken
      query := options.query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.nexusOperation error))

private partial def collectNexusOperationExecutionPages
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : NexusOperationListOptions) (nextPageToken : ByteArray)
    (pagesFetched : Nat)
    (accumulated : Array
      _root_.temporal.api.nexus.v1.NexusOperationExecutionListInfo) :
    IO (Except Error (Array
      _root_.temporal.api.nexus.v1.NexusOperationExecutionListInfo)) := do
  let response ← match ← client.listNexusOperationExecutionsPage cancellation
      { query := options.query, pageSize := options.pageSize } nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.operations
  if response.next_page_token.isEmpty then pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.nexusOperationPageLimitExceeded options.maximumPages))
  else
    collectNexusOperationExecutionPages client cancellation options
      response.next_page_token (pagesFetched + 1) accumulated

/-- Collect a bounded Nexus operation visibility listing. -/
def listNexusOperationExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : NexusOperationListOptions := {}) :
    IO (Except Error (Array
      _root_.temporal.api.nexus.v1.NexusOperationExecutionListInfo)) := do
  if options.maximumPages == 0 then
    return .error (.invalidNexusOperationPageLimit options.maximumPages)
  match nexusOperationPageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ =>
      collectNexusOperationExecutionPages client cancellation options
        ByteArray.empty 0 #[]

/-- Count Nexus operations matching one visibility query. -/
def countNexusOperationExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (query : String := "") :
    IO (Except Error CountNexusOperationExecutionsResponse) := do
  match ← client.service.countNexusOperationExecutions cancellation {
      «namespace» := client.config.temporalNamespace
      query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.nexusOperation error))

private def batchOperationPageSize (pageSize : Nat) : Except Error Int32 := do
  if maximumWorkflowListPageSize < pageSize then
    throw (.invalidBatchOperationPageSize pageSize)
  pure (Int32.ofInt (Int.ofNat pageSize))

def listBatchOperationsPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : BatchOperationListPageOptions := {})
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error ListBatchOperationsResponse) := do
  let pageSize ← match batchOperationPageSize options.pageSize with
    | .ok value => pure value
    | .error error => return .error error
  match ← client.service.listBatchOperations cancellation {
      «namespace» := client.config.temporalNamespace
      page_size := pageSize
      next_page_token := nextPageToken
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.batchOperation error))

private partial def collectBatchOperationPages
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : BatchOperationListOptions) (nextPageToken : ByteArray)
    (pagesFetched : Nat)
    (accumulated : Array _root_.temporal.api.batch.v1.BatchOperationInfo) :
    IO (Except Error (Array _root_.temporal.api.batch.v1.BatchOperationInfo)) := do
  let response ← match ← client.listBatchOperationsPage cancellation
      { pageSize := options.pageSize } nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.operation_info
  if response.next_page_token.isEmpty then pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.batchOperationPageLimitExceeded options.maximumPages))
  else
    collectBatchOperationPages client cancellation options
      response.next_page_token (pagesFetched + 1) accumulated

def listBatchOperations
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : BatchOperationListOptions := {}) :
    IO (Except Error (Array _root_.temporal.api.batch.v1.BatchOperationInfo)) := do
  if options.maximumPages == 0 then
    return .error (.invalidBatchOperationPageLimit options.maximumPages)
  match batchOperationPageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ =>
      collectBatchOperationPages client cancellation options
        ByteArray.empty 0 #[]

def listWorkflowRulesPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error Temporal.WorkflowClient.ListWorkflowRulesResponse) := do
  match ← client.service.listWorkflowRules cancellation {
      «namespace» := client.config.temporalNamespace
      next_page_token := nextPageToken
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.workflowRule error))

private partial def collectWorkflowRulePages
    (client : Client) (cancellation : Grpc.Cancellation)
    (maximumPages : Nat) (nextPageToken : ByteArray) (pagesFetched : Nat)
    (accumulated : Array WorkflowRule) :
    IO (Except Error (Array WorkflowRule)) := do
  let response ← match ← client.listWorkflowRulesPage cancellation nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.rules
  if response.next_page_token.isEmpty then pure (.ok accumulated)
  else if maximumPages <= pagesFetched + 1 then
    pure (.error (.workflowRulePageLimitExceeded maximumPages))
  else
    collectWorkflowRulePages client cancellation maximumPages
      response.next_page_token (pagesFetched + 1) accumulated

def listWorkflowRules
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkflowRuleListOptions := {}) :
    IO (Except Error (Array WorkflowRule)) := do
  if options.maximumPages == 0 then
    return .error (.invalidWorkflowRulePageLimit options.maximumPages)
  collectWorkflowRulePages client cancellation options.maximumPages
    ByteArray.empty 0 #[]

def registerNamespace
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : RegisterNamespaceRequest) : IO (Except Error Unit) := do
  unless Temporal.Identifiers.isSafeNonBlank request.«namespace» do
    return .error (.invalidNamespaceManagementRequest "Namespace name is invalid")
  match ← client.service.registerNamespace cancellation request with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.namespaceManagement error))

private def namespaceDescriptionMatches
    (request : Temporal.WorkflowClient.DescribeNamespaceRequest)
    (response : NamespaceDescription) : Bool :=
  response.namespace_info.any fun info =>
    if !request.«namespace».isEmpty then info.name == request.«namespace»
    else info.id == request.id

private def describeNamespaceRequest
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : Temporal.WorkflowClient.DescribeNamespaceRequest) :
    IO (Except Error NamespaceDescription) := do
  match ← client.service.describeNamespace cancellation request with
  | .error error => pure (.error (.namespaceManagement error))
  | .ok response =>
      if namespaceDescriptionMatches request response then pure (.ok response)
      else pure (.error (.invalidNamespaceManagementRequest
        "Namespace Describe response does not match its selector"))

def describeNamespace
    (client : Client) (cancellation : Grpc.Cancellation)
    (name : String) (weakConsistency := false) :
    IO (Except Error NamespaceDescription) := do
  unless Temporal.Identifiers.isSafeNonBlank name do
    return .error (.invalidNamespaceManagementRequest "Namespace name is invalid")
  describeNamespaceRequest client cancellation {
    «namespace» := name, weak_consistency := weakConsistency
  }

def describeNamespaceById
    (client : Client) (cancellation : Grpc.Cancellation)
    (id : String) (weakConsistency := false) :
    IO (Except Error NamespaceDescription) := do
  unless Temporal.Identifiers.isSafeNonBlank id do
    return .error (.invalidNamespaceManagementRequest "Namespace ID is invalid")
  describeNamespaceRequest client cancellation { id, weak_consistency := weakConsistency }

private def namespacePageSize (pageSize : Nat) : Except Error Int32 := do
  if maximumWorkflowListPageSize < pageSize then
    throw (.invalidNamespacePageSize pageSize)
  pure (Int32.ofInt (Int.ofNat pageSize))

def listNamespacesPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : NamespaceListPageOptions := {})
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error Temporal.WorkflowClient.ListNamespacesResponse) := do
  let pageSize ← match namespacePageSize options.pageSize with
    | .ok value => pure value
    | .error error => return .error error
  match ← client.service.listNamespaces cancellation {
      page_size := pageSize
      next_page_token := nextPageToken
      namespace_filter := options.namespaceFilter
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.namespaceManagement error))

private partial def collectNamespacePages
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : NamespaceListOptions) (nextPageToken : ByteArray)
    (pagesFetched : Nat) (accumulated : Array NamespaceDescription) :
    IO (Except Error (Array NamespaceDescription)) := do
  let response ← match ← client.listNamespacesPage cancellation {
      pageSize := options.pageSize
      namespaceFilter := options.namespaceFilter
    } nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.namespaces
  if response.next_page_token.isEmpty then pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.namespacePageLimitExceeded options.maximumPages))
  else
    collectNamespacePages client cancellation options response.next_page_token
      (pagesFetched + 1) accumulated

def listNamespaces
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : NamespaceListOptions := {}) :
    IO (Except Error (Array NamespaceDescription)) := do
  if options.maximumPages == 0 then
    return .error (.invalidNamespacePageLimit options.maximumPages)
  match namespacePageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ => collectNamespacePages client cancellation options ByteArray.empty 0 #[]

def updateNamespace
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateNamespaceRequest) : IO (Except Error UpdateNamespaceResponse) := do
  unless Temporal.Identifiers.isSafeNonBlank request.«namespace» do
    return .error (.invalidNamespaceManagementRequest "Namespace name is invalid")
  match ← client.service.updateNamespace cancellation request with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.namespaceManagement error))

/-- Invoke Temporal's legacy Namespace deprecation operation. -/
def deprecateNamespace
    (client : Client) (cancellation : Grpc.Cancellation)
    (name : String) (securityToken : String := "") : IO (Except Error Unit) := do
  unless Temporal.Identifiers.isSafeNonBlank name do
    return .error (.invalidNamespaceManagementRequest "Namespace name is invalid")
  match ← client.service.deprecateNamespace cancellation {
      «namespace» := name, security_token := securityToken
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.namespaceManagement error))

def getClusterInfo
    (client : Client) (cancellation : Grpc.Cancellation) :
    IO (Except Error ClusterInfo) := do
  match ← client.service.getClusterInfo cancellation with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.clusterMetadata error))

def getSystemInfo
    (client : Client) (cancellation : Grpc.Cancellation) :
    IO (Except Error SystemInfo) := do
  match ← client.service.getSystemInfo cancellation with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.clusterMetadata error))

def getSearchAttributes
    (client : Client) (cancellation : Grpc.Cancellation) :
    IO (Except Error SearchAttributeCatalog) := do
  match ← client.service.getSearchAttributes cancellation with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.clusterMetadata error))

def describeTaskQueue
    (client : Client) (cancellation : Grpc.Cancellation)
    (taskQueue : String)
    (taskQueueType : TaskQueueType := Temporal.Proto.taskQueueTypeWorkflow)
    (reportStats := false) (reportConfig := false) :
    IO (Except Error TaskQueueDescription) := do
  unless Temporal.Identifiers.isSafeNonBlank taskQueue do
    return .error (.invalidTaskQueueOptions "Task Queue name is invalid")
  match ← client.service.describeTaskQueue cancellation {
      «namespace» := client.config.temporalNamespace
      task_queue := some { name := taskQueue }
      task_queue_type := taskQueueType
      report_stats := reportStats
      report_config := reportConfig
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.taskQueue error))

def listTaskQueuePartitions
    (client : Client) (cancellation : Grpc.Cancellation)
    (taskQueue : String) : IO (Except Error TaskQueuePartitions) := do
  unless Temporal.Identifiers.isSafeNonBlank taskQueue do
    return .error (.invalidTaskQueueOptions "Task Queue name is invalid")
  match ← client.service.listTaskQueuePartitions cancellation {
      «namespace» := client.config.temporalNamespace
      task_queue := some { name := taskQueue }
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.taskQueue error))

def updateTaskQueueConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateTaskQueueConfigRequest) :
    IO (Except Error UpdateTaskQueueConfigResponse) := do
  unless Temporal.Identifiers.isSafeNonBlank request.task_queue do
    return .error (.invalidTaskQueueOptions "Task Queue name is invalid")
  let request := { request with
    «namespace» := client.config.temporalNamespace
    identity := client.config.identity
  }
  match ← client.service.updateTaskQueueConfig cancellation request with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.taskQueue error))

private def validWorkerConfig (config : WorkerConfig) : Bool :=
  0 <= config.workflow_cache_size &&
    match config.poller_behavior with
    | none => true
    | some (.simple_poller_behavior behavior) => 0 < behavior.max_pollers
    | some (.autoscaling_poller_behavior behavior) =>
        0 < behavior.min_pollers && behavior.min_pollers <= behavior.initial_pollers &&
          behavior.initial_pollers <= behavior.max_pollers

private def workerSelector (workerInstanceKey : String) : WorkerSelector := {
  selector := some (.worker_instance_key workerInstanceKey)
}

def fetchWorkerConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (workerInstanceKey resourceId reason : String) : IO (Except Error WorkerConfig) := do
  unless Temporal.Identifiers.isSafeNonBlank workerInstanceKey &&
      Temporal.Identifiers.isSafeNonBlank resourceId &&
      Temporal.Identifiers.isSafeNonBlank reason do
    return .error (.invalidWorkerConfigOptions "Worker selector, resource ID, or reason is invalid")
  match ← client.service.fetchWorkerConfig cancellation {
      «namespace» := client.config.temporalNamespace
      identity := client.config.identity
      reason
      selector := some (workerSelector workerInstanceKey)
      resource_id := resourceId
    } with
  | .error error => pure (.error (.workerConfig error))
  | .ok response =>
      let some config := response.worker_config | return .error .invalidWorkerConfigOutcome
      if validWorkerConfig config then pure (.ok config)
      else pure (.error .invalidWorkerConfigOutcome)

def updateWorkerConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (workerInstanceKey resourceId reason : String) (config : WorkerConfig)
    (updatePaths : Array String) : IO (Except Error WorkerConfig) := do
  unless Temporal.Identifiers.isSafeNonBlank workerInstanceKey &&
      Temporal.Identifiers.isSafeNonBlank resourceId &&
      Temporal.Identifiers.isSafeNonBlank reason do
    return .error (.invalidWorkerConfigOptions "Worker selector, resource ID, or reason is invalid")
  unless validWorkerConfig config do
    return .error (.invalidWorkerConfigOptions "Worker configuration is invalid")
  if updatePaths.isEmpty || updatePaths.any (fun path => !Temporal.Identifiers.isSafeNonBlank path) then
    return .error (.invalidWorkerConfigOptions "Worker configuration update mask is invalid")
  match ← client.service.updateWorkerConfig cancellation {
      «namespace» := client.config.temporalNamespace
      identity := client.config.identity
      reason
      worker_config := some config
      update_mask := some { paths := updatePaths }
      selector := some (workerSelector workerInstanceKey)
      resource_id := resourceId
    } with
  | .error error => pure (.error (.workerConfig error))
  | .ok response =>
      match response.response with
      | some (.worker_config observed) =>
          if validWorkerConfig observed then pure (.ok observed)
          else pure (.error .invalidWorkerConfigOutcome)
      | _ => pure (.error .invalidWorkerConfigOutcome)

/-- Publish one canonical heartbeat snapshot for a Worker grouping. -/
def recordWorkerHeartbeat
    (client : Client) (cancellation : Grpc.Cancellation)
    (resourceId : String) (heartbeats : Array WorkerHeartbeat) :
    IO (Except Error Unit) := do
  unless Temporal.Identifiers.isSafeNonBlank resourceId do
    return .error (.invalidWorkerHeartbeat "Worker grouping resource ID is invalid")
  if heartbeats.isEmpty then
    return .error (.invalidWorkerHeartbeat "Worker heartbeat batch is empty")
  for heartbeat in heartbeats do
    unless Temporal.Identifiers.isSafeNonBlank heartbeat.worker_instance_key &&
        Temporal.Identifiers.isSafeNonBlank heartbeat.worker_identity &&
        Temporal.Identifiers.isSafeNonBlank heartbeat.task_queue do
      return .error (.invalidWorkerHeartbeat "Worker heartbeat identity is invalid")
  match ← client.service.recordWorkerHeartbeat cancellation {
      «namespace» := client.config.temporalNamespace
      identity := client.config.identity
      worker_heartbeat := heartbeats
      resource_id := resourceId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.workerVisibility error))

private def workerPageSize (pageSize : Nat) : Except Error Int32 := do
  if maximumWorkflowListPageSize < pageSize then
    throw (.invalidWorkerPageSize pageSize)
  pure (Int32.ofInt (Int.ofNat pageSize))

def listWorkersPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkerListPageOptions := {})
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error Temporal.WorkflowClient.ListWorkersResponse) := do
  let pageSize ← match workerPageSize options.pageSize with
    | .ok value => pure value
    | .error error => return .error error
  match ← client.service.listWorkers cancellation {
      «namespace» := client.config.temporalNamespace
      page_size := pageSize
      next_page_token := nextPageToken
      query := options.query
      include_system_workers := options.includeSystemWorkers
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.workerVisibility error))

private partial def collectWorkerPages
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkerListOptions) (nextPageToken : ByteArray)
    (pagesFetched : Nat) (accumulated : Array WorkerListInfo) :
    IO (Except Error (Array WorkerListInfo)) := do
  let response ← match ← client.listWorkersPage cancellation {
      query := options.query
      pageSize := options.pageSize
      includeSystemWorkers := options.includeSystemWorkers
    } nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.workers
  if response.next_page_token.isEmpty then pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.workerPageLimitExceeded options.maximumPages))
  else
    collectWorkerPages client cancellation options response.next_page_token
      (pagesFetched + 1) accumulated

def listWorkers
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkerListOptions := {}) : IO (Except Error (Array WorkerListInfo)) := do
  if options.maximumPages == 0 then
    return .error (.invalidWorkerPageLimit options.maximumPages)
  match workerPageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ => collectWorkerPages client cancellation options ByteArray.empty 0 #[]

def describeWorker
    (client : Client) (cancellation : Grpc.Cancellation)
    (workerInstanceKey : String) : IO (Except Error WorkerInfo) := do
  unless Temporal.Identifiers.isSafeNonBlank workerInstanceKey do
    return .error .invalidWorkerDescription
  match ← client.service.describeWorker cancellation {
      «namespace» := client.config.temporalNamespace
      worker_instance_key := workerInstanceKey
    } with
  | .error error => pure (.error (.workerVisibility error))
  | .ok response =>
      let some info := response.worker_info | return .error .invalidWorkerDescription
      if info.worker_heartbeat.any (·.worker_instance_key == workerInstanceKey) then
        pure (.ok info)
      else pure (.error .invalidWorkerDescription)

def countWorkers
    (client : Client) (cancellation : Grpc.Cancellation)
    (query : String := "") (includeSystemWorkers := false) :
    IO (Except Error WorkerCountResponse) := do
  match ← client.service.countWorkers cancellation {
      «namespace» := client.config.temporalNamespace
      query
      include_system_workers := includeSystemWorkers
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.workerVisibility error))

private def schedulePageSize (pageSize : Nat) : Except Error Int32 := do
  if maximumWorkflowListPageSize < pageSize then
    throw (.invalidSchedulePageSize pageSize)
  pure (Int32.ofInt (Int.ofNat pageSize))

/-- Fetch one Schedule visibility page, preserving its opaque token. -/
def listSchedulesPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : ScheduleListPageOptions := {})
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error ListSchedulesResponse) := do
  let pageSize ← match schedulePageSize options.pageSize with
    | .ok pageSize => pure pageSize
    | .error error => return .error error
  match ← client.service.listSchedules cancellation {
      «namespace» := client.config.temporalNamespace
      maximum_page_size := pageSize
      next_page_token := nextPageToken
      query := options.query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.schedule error))

private partial def collectSchedulePages
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : ScheduleListOptions) (nextPageToken : ByteArray)
    (pagesFetched : Nat) (accumulated : Array ScheduleListEntry) :
    IO (Except Error (Array ScheduleListEntry)) := do
  let response ← match ← client.listSchedulesPage cancellation
      { query := options.query, pageSize := options.pageSize } nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.schedules
  if response.next_page_token.isEmpty then
    pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.schedulePageLimitExceeded options.maximumPages))
  else
    collectSchedulePages client cancellation options response.next_page_token
      (pagesFetched + 1) accumulated

/-- Collect Schedule visibility pages under one cancellation capability. -/
def listSchedules
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : ScheduleListOptions := {}) :
    IO (Except Error (Array ScheduleListEntry)) := do
  if options.maximumPages == 0 then
    return .error (.invalidSchedulePageLimit options.maximumPages)
  match schedulePageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ => collectSchedulePages client cancellation options ByteArray.empty 0 #[]

/-- Count Schedules matching one Temporal Visibility Query Language expression. -/
def countSchedules
    (client : Client) (cancellation : Grpc.Cancellation)
    (query : String := "") : IO (Except Error CountSchedulesResponse) := do
  match ← client.service.countSchedules cancellation {
      «namespace» := client.config.temporalNamespace
      query
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.schedule error))

private def validateWorkerDeploymentName (name : String) : Except Error Unit :=
  Config.validateField .workerDeploymentName name

private def validateWorkerBuildId (buildId : String) : Except Error Unit :=
  Config.validateField .workerBuildId buildId

/-- Create a modern Worker Deployment with an SDK-generated idempotency key. -/
def createWorkerDeployment
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName : String) :
    IO (Except Error Temporal.WorkflowClient.CreateWorkerDeploymentResponse) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← client.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  match ← client.service.createWorkerDeployment cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_name := deploymentName
      identity := client.config.identity
      request_id := requestId
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.workerDeployment error))

def describeWorkerDeployment
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName : String) :
    IO (Except Error Temporal.WorkflowClient.DescribeWorkerDeploymentResponse) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.service.describeWorkerDeployment cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_name := deploymentName
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.workerDeployment error))

/-- Fetch one Worker Deployment page while preserving its opaque token. -/
def listWorkerDeploymentsPage
    (client : Client) (cancellation : Grpc.Cancellation)
    (pageSize : Nat := 1000)
    (nextPageToken : ByteArray := ByteArray.empty) :
    IO (Except Error Temporal.WorkflowClient.ListWorkerDeploymentsResponse) := do
  if maximumWorkflowListPageSize < pageSize then
    return .error (.invalidWorkerDeploymentPageSize pageSize)
  match ← client.service.listWorkerDeployments cancellation {
      «namespace» := client.config.temporalNamespace
      page_size := Int32.ofInt (Int.ofNat pageSize)
      next_page_token := nextPageToken
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.workerDeployment error))

private partial def collectWorkerDeploymentPages
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkerDeploymentListOptions) (nextPageToken : ByteArray)
    (pagesFetched : Nat) (accumulated : Array WorkerDeploymentSummary) :
    IO (Except Error (Array WorkerDeploymentSummary)) := do
  let response ← match ← client.listWorkerDeploymentsPage cancellation
      options.pageSize nextPageToken with
    | .ok response => pure response
    | .error error => return .error error
  let accumulated := accumulated ++ response.worker_deployments
  if response.next_page_token.isEmpty then
    pure (.ok accumulated)
  else if options.maximumPages <= pagesFetched + 1 then
    pure (.error (.workerDeploymentPageLimitExceeded options.maximumPages))
  else
    collectWorkerDeploymentPages client cancellation options
      response.next_page_token (pagesFetched + 1) accumulated

/-- Collect Worker Deployments under a bounded opaque-token pagination loop. -/
def listWorkerDeployments
    (client : Client) (cancellation : Grpc.Cancellation)
    (options : WorkerDeploymentListOptions := {}) :
    IO (Except Error (Array WorkerDeploymentSummary)) := do
  if options.maximumPages == 0 then
    return .error (.invalidWorkerDeploymentPageLimit options.maximumPages)
  if maximumWorkflowListPageSize < options.pageSize then
    return .error (.invalidWorkerDeploymentPageSize options.pageSize)
  collectWorkerDeploymentPages client cancellation options ByteArray.empty 0 #[]

def setWorkerDeploymentCurrentVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName buildId : String) (conflictToken : ByteArray)
    (ignoreMissingTaskQueues : Bool := false)
    (allowNoPollers : Bool := false) : IO (Except Error ByteArray) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match validateWorkerBuildId buildId with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.service.setWorkerDeploymentCurrentVersion cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_name := deploymentName
      build_id := buildId
      conflict_token := conflictToken
      identity := client.config.identity
      ignore_missing_task_queues := ignoreMissingTaskQueues
      allow_no_pollers := allowNoPollers
    } with
  | .ok response => pure (.ok response.conflict_token)
  | .error error => pure (.error (.workerDeployment error))

def setWorkerDeploymentRampingVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName buildId : String) (percentage : Float32)
    (conflictToken : ByteArray) (ignoreMissingTaskQueues : Bool := false)
    (allowNoPollers : Bool := false) : IO (Except Error ByteArray) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match validateWorkerBuildId buildId with
  | .error error => return .error error
  | .ok () => pure ()
  if !percentage.isFinite || percentage < 0.0 || percentage > 100.0 then
    return .error (.workerDeployment .invalidWorkerDeploymentRequest)
  match ← client.service.setWorkerDeploymentRampingVersion cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_name := deploymentName
      build_id := buildId
      percentage
      conflict_token := conflictToken
      identity := client.config.identity
      ignore_missing_task_queues := ignoreMissingTaskQueues
      allow_no_pollers := allowNoPollers
    } with
  | .ok response => pure (.ok response.conflict_token)
  | .error error => pure (.error (.workerDeployment error))

private def workerDeploymentVersion
    (deploymentName buildId : String) :
    _root_.temporal.api.deployment.v1.WorkerDeploymentVersion := {
  deployment_name := deploymentName
  build_id := buildId
}

def createWorkerDeploymentVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName buildId : String)
    (computeConfig : Option _root_.temporal.api.compute.v1.ComputeConfig := none) :
    IO (Except Error Unit) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match validateWorkerBuildId buildId with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← client.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  match ← client.service.createWorkerDeploymentVersion cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_version := some (workerDeploymentVersion deploymentName buildId)
      compute_config := computeConfig
      identity := client.config.identity
      request_id := requestId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.workerDeployment error))

def describeWorkerDeploymentVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName buildId : String) (reportTaskQueueStats : Bool := false) :
    IO (Except Error Temporal.WorkflowClient.DescribeWorkerDeploymentVersionResponse) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match validateWorkerBuildId buildId with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.service.describeWorkerDeploymentVersion cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_version := some (workerDeploymentVersion deploymentName buildId)
      report_task_queue_stats := reportTaskQueueStats
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.workerDeployment error))

def deleteWorkerDeploymentVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName buildId : String) (skipDrainage : Bool := false) :
    IO (Except Error Unit) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match validateWorkerBuildId buildId with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.service.deleteWorkerDeploymentVersion cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_version := some (workerDeploymentVersion deploymentName buildId)
      skip_drainage := skipDrainage
      identity := client.config.identity
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.workerDeployment error))

def deleteWorkerDeployment
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName : String) : IO (Except Error Unit) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.service.deleteWorkerDeployment cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_name := deploymentName
      identity := client.config.identity
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.workerDeployment error))

/-- Set the manager to this Client (`none`) or to an explicit identity (`some`). -/
def setWorkerDeploymentManager
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName : String) (managerIdentity : Option String := none)
    (conflictToken : ByteArray := ByteArray.empty) : IO (Except Error ByteArray) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  if managerIdentity.any (fun identity =>
      !identity.isEmpty && !Temporal.Identifiers.isSafeNonBlank identity) then
    return .error (.invalidField .identity (managerIdentity.getD ""))
  let newManagerIdentity := match managerIdentity with
    | some identity => some (.manager_identity identity)
    | none => some (.self true)
  match ← client.service.setWorkerDeploymentManager cancellation {
      «namespace» := client.config.temporalNamespace
      deployment_name := deploymentName
      new_manager_identity := newManagerIdentity
      conflict_token := conflictToken
      identity := client.config.identity
    } with
  | .ok response => pure (.ok response.conflict_token)
  | .error error => pure (.error (.workerDeployment error))

def updateWorkerDeploymentVersionMetadata
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName buildId : String)
    (update : WorkerDeploymentVersionMetadataUpdate) :
    IO (Except Error WorkerDeploymentVersionMetadata) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match validateWorkerBuildId buildId with
  | .error error => return .error error
  | .ok () => pure ()
  let request := { update with
    «namespace» := client.config.temporalNamespace
    version := ""
    deployment_version := some (workerDeploymentVersion deploymentName buildId)
    identity := client.config.identity
  }
  match ← client.service.updateWorkerDeploymentVersionMetadata cancellation request with
  | .error error => pure (.error (.workerDeployment error))
  | .ok response =>
      let some metadata := response.metadata
        | return .error (.workerDeployment .invalidWorkerDeploymentRequest)
      pure (.ok metadata)

private def deploymentComputeValidationRequest
    (client : Client) (deploymentName buildId : String)
    (update : WorkerDeploymentVersionComputeConfigUpdate) :
    WorkerDeploymentVersionComputeConfigValidation := {
  «namespace» := client.config.temporalNamespace
  deployment_version := some (workerDeploymentVersion deploymentName buildId)
  compute_config_scaling_groups := update.compute_config_scaling_groups
  remove_compute_config_scaling_groups := update.remove_compute_config_scaling_groups
  identity := client.config.identity
}

def validateWorkerDeploymentVersionComputeConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName buildId : String)
    (update : WorkerDeploymentVersionComputeConfigUpdate) : IO (Except Error Unit) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match validateWorkerBuildId buildId with
  | .error error => return .error error
  | .ok () => pure ()
  match ← client.service.validateWorkerDeploymentVersionComputeConfig cancellation
      (deploymentComputeValidationRequest client deploymentName buildId update) with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.workerDeployment error))

def updateWorkerDeploymentVersionComputeConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (deploymentName buildId : String)
    (update : WorkerDeploymentVersionComputeConfigUpdate) : IO (Except Error Unit) := do
  match validateWorkerDeploymentName deploymentName with
  | .error error => return .error error
  | .ok () => pure ()
  match validateWorkerBuildId buildId with
  | .error error => return .error error
  | .ok () => pure ()
  let requestId ← match ← client.nextRequestId with
    | .ok requestId => pure requestId
    | .error error => return .error error
  let request := { update with
    «namespace» := client.config.temporalNamespace
    deployment_version := some (workerDeploymentVersion deploymentName buildId)
    identity := client.config.identity
    request_id := requestId
  }
  match ← client.service.updateWorkerDeploymentVersionComputeConfig cancellation request with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.workerDeployment error))

/-- Exact Start followed by cancellable, codec-based close-result retrieval. -/
def executeWorkflow
    (client : Client)
    (workflow : WorkflowDefinition Input Result)
    (input : Input)
    (options : WorkflowOptions)
    (cancellation : Grpc.Cancellation)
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
