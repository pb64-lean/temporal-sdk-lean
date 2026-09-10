module

public import Grpc.Cancellation
public import Temporal.Worker.Client
public import Temporal.Worker.WorkerCommands
public import Std.Sync.Mutex

public section

/-!
# Shared Worker Command poller

One connection owns one manager for its namespace and grouping key. Worker
runtimes acquire leases from that manager; the first lease starts the system
Nexus poller and the last lease cancels and joins it. Thus multiple Workers on
the same client do not compete on duplicate process-control pollers.
-/

namespace Temporal.Worker.WorkerCommandPoller

abbrev Service := Temporal.WorkerClient.Service
abbrev ClientError := Temporal.WorkerClient.Error
abbrev NexusTask := Temporal.WorkerClient.PollNexusResponse

def taskQueue (temporalNamespace groupingKey : String) : String :=
  s!"temporal-sys/worker-commands/{temporalNamespace}/{groupingKey}"

structure Effects where
  retryDelayMilliseconds : Nat := 100
  sleepMilliseconds : Nat → IO Unit := fun milliseconds =>
    IO.sleep milliseconds.toUInt32
  reportFailure : String → IO Unit := fun detail => do
    try IO.eprintln detail catch _ => pure ()

private abbrev PollTask := Task (Except IO.Error Unit)

private structure Generation where
  cancellation : Grpc.Cancellation
  readiness : IO.Promise (Option Unit)
  task : PollTask

private structure State where
  nextLeaseId : Nat := 1
  leases : List Nat := []
  generation : Option Generation := none

structure Manager where
  private mk ::
  registry : Temporal.Worker.WorkerCommands.Registry
  private service : Service
  private temporalNamespace : String
  private groupingKey : String
  private identity : String
  private effects : Effects
  private state : Std.Mutex State

structure Seed where
  private mk ::
  private state : Std.Mutex State

structure Lease where
  private mk ::
  private manager : Manager
  private id : Nat
  private readiness : IO.Promise (Option Unit)

namespace Seed

def create : IO Seed := do
  pure (.mk (← Std.Mutex.new {}))

def bind
    (seed : Seed)
    (service : Service)
    (temporalNamespace groupingKey identity : String)
    (registry : Temporal.Worker.WorkerCommands.Registry)
    (effects : Effects := {}) : Manager :=
  .mk registry service temporalNamespace groupingKey identity effects seed.state

end Seed

namespace Manager

def create
    (service : Service)
    (temporalNamespace groupingKey identity : String)
    (registry : Temporal.Worker.WorkerCommands.Registry)
    (effects : Effects := {}) : IO Manager := do
  pure ((← Seed.create).bind service temporalNamespace groupingKey identity
    registry effects)

private def pollRequest (manager : Manager) :
    _root_.temporal.api.workflowservice.v1.PollNexusTaskQueueRequest := {
  «namespace» := manager.temporalNamespace
  task_queue := some {
    name := taskQueue manager.temporalNamespace manager.groupingKey
    kind := .TASK_QUEUE_KIND_WORKER_COMMANDS
  }
  identity := manager.identity
  worker_instance_key := manager.groupingKey
}

private def report (manager : Manager) (detail : String) : IO Unit :=
  try manager.effects.reportFailure detail catch _ => pure ()

private def complete
    (manager : Manager) (task : NexusTask)
    (response : Temporal.Worker.WorkerCommands.ExecuteResponse) : IO Unit := do
  let encoded ← match
      _root_.temporal.api.nexusservices.workerservice.v1.ExecuteCommandsResponse.encode
        response with
    | Except.ok encoded => pure encoded
    | Except.error error =>
        manager.report s!"could not encode a Worker Command response: {repr error}"
        return
  let result ← try
    manager.service.completeNexusTask {
      «namespace» := manager.temporalNamespace
      identity := manager.identity
      task_token := task.task_token
      poller_group_id := task.poller_group_id
      response := some {
        variant := some (.start_operation {
          variant := some (.sync_success {
            payload := some { data := encoded }
          })
        })
      }
    }
  catch _ =>
    pure (.error (.transport .actionFailed))
  if let .error error := result then
    manager.report s!"could not complete a Worker Command task: {repr error}"

private def handle (manager : Manager) (task : NexusTask) : IO Unit := do
  if task.task_token.isEmpty then
    manager.report "Temporal returned a Worker Command task without a task token"
    return
  let some request := task.request
    | manager.report "Temporal returned a Worker Command task without a request"
      return
  let some (.start_operation start) := request.variant
    | manager.report "Temporal returned a non-start Worker Command request"
      return
  let payload := start.payload.map (·.data) |>.getD ByteArray.empty
  let decoded :=
    _root_.temporal.api.nexusservices.workerservice.v1.ExecuteCommandsRequest.decode
      payload
  let Except.ok request := decoded
    | manager.report "Temporal returned an invalid Worker Command payload"
      return
  let response ← manager.registry.execute request
  manager.complete task response

private partial def loop
    (manager : Manager) (cancellation : Grpc.Cancellation)
    (readiness : IO.Promise (Option Unit)) : IO Unit := do
  if ← cancellation.isCancelled then return
  readiness.resolve (some ())
  let result ← try
    manager.service.pollNexusTask cancellation manager.pollRequest
  catch _ =>
    pure (.error (.transport .actionFailed))
  match result with
  | .ok (some task) =>
      manager.handle task
      manager.loop cancellation readiness
  | .ok none => manager.loop cancellation readiness
  | .error error =>
      if ← cancellation.isCancelled then return
      manager.report s!"Worker Command polling failed: {repr error}"
      try manager.effects.sleepMilliseconds manager.effects.retryDelayMilliseconds
      catch _ => pure ()
      manager.loop cancellation readiness

/-- Acquire the shared poller, starting it exactly once for the first lease. -/
def acquire (manager : Manager) : IO (Option Lease) :=
  manager.state.atomically do
    let state ← get
    let id := state.nextLeaseId
    let generation? ← match state.generation with
      | some generation => pure (some generation)
      | none => do
          let cancellation ← Grpc.Cancellation.create
          let readiness : IO.Promise (Option Unit) ← IO.Promise.new
          let task? : Except IO.Error PollTask ← try
            pure (Except.ok (← IO.asTask (manager.loop cancellation readiness)
              Task.Priority.dedicated))
          catch error => pure (Except.error error)
          match task? with
          | Except.ok task =>
              pure (some ({ cancellation, readiness, task } : Generation))
          | Except.error _ => pure none
    let some generation := generation? | return none
    set ({
      nextLeaseId := id + 1
      leases := id :: state.leases
      generation := some generation
    } : State)
    pure (some (.mk manager id generation.readiness))

def leaseCount (manager : Manager) : IO Nat :=
  manager.state.atomically do pure (← get).leases.length

end Manager

namespace Lease

def awaitPollingStarted (lease : Lease) : IO Unit := do
  discard <| IO.wait lease.readiness.result?

/-- Release one lease; the last release cancels and joins the exact poll task. -/
def release (lease : Lease) : IO Unit :=
  lease.manager.state.atomically do
    let state ← get
    let leases := state.leases.filter (· != lease.id)
    if leases.isEmpty && state.leases.contains lease.id then
      match state.generation with
      | none => set { state with leases }
      | some generation =>
          generation.cancellation.cancel
          discard <| IO.wait generation.task
          set { state with leases, generation := none }
    else
      set { state with leases }

end Lease

end Temporal.Worker.WorkerCommandPoller
