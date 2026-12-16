module

public import Grpc.Cancellation
public import Std.Sync.Mutex

public section

/-!
# Worker slot suppliers

Slot suppliers own admission permits independently of poller counts. The same
lease contract serves Workflow, Activity, Local Activity, and Nexus work:
reservation is cancellable, eager admission is nonblocking, use is published
at most once, and release is exactly once even when cleanup paths race.
-/

namespace Temporal.Worker.SlotSupplier

inductive Kind where
  | workflow
  | activity
  | localActivity
  | nexus
deriving BEq, DecidableEq, Repr

structure ReservationContext where
  kind : Kind
  taskQueue : String
  workerIdentity : String
  isSticky : Bool := false
  issuedSlots : Nat := 0
deriving BEq, Repr

structure SlotInfo where
  typeName : String := ""
  taskQueue : String := ""
  workflowId : String := ""
  runId : String := ""
  activityId : String := ""
deriving BEq, Repr

structure Permit where
  token : ByteArray := ByteArray.empty
deriving BEq

structure Callbacks where
  reserve : ReservationContext → Grpc.Cancellation → IO (Option Permit)
  tryReserve : ReservationContext → IO (Option Permit)
  markUsed : Permit → SlotInfo → IO Unit := fun _ _ => pure ()
  release : Permit → Option SlotInfo → IO Unit := fun _ _ => pure ()

private structure LeaseState where
  used : Option SlotInfo := none
  released : Bool := false

structure Lease where
  private mk ::
  private permit : Permit
  private callbacks : Callbacks
  private state : Std.Mutex LeaseState

structure Supplier where
  kind : String
  maximumSlots : Option Nat := none
  private callbacks : Callbacks

/--
One coherent admission policy for every kind of work owned by a Worker.
Each supplier retains independent permit ownership while the tuner makes the
four required policies impossible to omit accidentally.
-/
structure Tuner where
  workflow : Supplier
  activity : Supplier
  localActivity : Supplier
  nexus : Supplier

namespace Lease

private def create (callbacks : Callbacks) (permit : Permit) : IO Lease := do
  pure (.mk permit callbacks (← Std.Mutex.new {}))

/-- Publish task metadata at most once and never after release. A caller
that rejects a failed callback still owns the permit and must release it. -/
def markUsed (lease : Lease) (info : SlotInfo)
    (rejectOnCallbackError : Bool := false) : IO Bool := do
  let publish ← lease.state.atomically do
    let state ← get
    if state.released || state.used.isSome then
      pure false
    else
      set { state with used := some info }
      pure true
  if publish then
    try lease.callbacks.markUsed lease.permit info
    catch _ => return !rejectOnCallbackError
  pure publish

/-- Release this permit exactly once, retaining the published task metadata. -/
def release (lease : Lease) : IO Bool := do
  let release? ← lease.state.atomically do
    let state ← get
    if state.released then
      pure none
    else
      set { state with released := true }
      pure (some state.used)
  match release? with
  | none => pure false
  | some used =>
      try lease.callbacks.release lease.permit used catch _ => pure ()
      pure true

end Lease

namespace Supplier

def custom
    (kind : String) (callbacks : Callbacks)
    (maximumSlots : Option Nat := none) : Supplier :=
  { kind, maximumSlots, callbacks }

def reserve
    (supplier : Supplier) (context : ReservationContext)
    (cancellation : Grpc.Cancellation) : IO (Option Lease) := do
  let some permit ← supplier.callbacks.reserve context cancellation
    | return none
  some <$> Lease.create supplier.callbacks permit

def tryReserve
    (supplier : Supplier) (context : ReservationContext) : IO (Option Lease) := do
  let some permit ← supplier.callbacks.tryReserve context | return none
  some <$> Lease.create supplier.callbacks permit

end Supplier

private structure FixedState where
  nextId : Nat := 1
  issued : Nat := 0
  wake : Grpc.Cancellation

private def natToken (value : Nat) : ByteArray :=
  toString value |>.toUTF8

private def tryFixed
    (capacity : Nat) (state : Std.Mutex FixedState) :
    IO (Except Grpc.Cancellation Permit) :=
  state.atomically do
    let current ← get
    -- Subscribe to exactly the generation in which capacity was exhausted.
    if current.issued >= capacity then
      pure (.error current.wake)
    else
      set { current with
        nextId := current.nextId + 1
        issued := current.issued + 1
      }
      pure (.ok { token := natToken current.nextId })

private partial def reserveFixed
    (capacity : Nat) (state : Std.Mutex FixedState)
    (cancellation : Grpc.Cancellation) : IO (Option Permit) := do
  if ← cancellation.isCancelled then return none
  let wake ← match ← tryFixed capacity state with
    | .ok permit => return some permit
    | .error wake => pure wake
  let selected ← (Std.Async.Selectable.one #[
    Std.Async.Selectable.case cancellation.selector fun _ => pure false,
    Std.Async.Selectable.case wake.selector fun _ => pure true
  ]).block
  if selected then reserveFixed capacity state cancellation else pure none

private def releaseFixed (state : Std.Mutex FixedState) : IO Unit := do
  let oldWake ← state.atomically do
    let current ← get
    let fresh ← Grpc.Cancellation.create
    set { current with issued := current.issued - 1, wake := fresh }
    pure current.wake
  oldWake.cancel

/-- A bounded fixed-size supplier. -/
def fixed (capacity : Nat) : IO (Option Supplier) := do
  if capacity == 0 then return none
  let wake ← Grpc.Cancellation.create
  let state ← Std.Mutex.new ({ wake } : FixedState)
  let callbacks : Callbacks := {
    reserve := fun _ cancellation => reserveFixed capacity state cancellation
    tryReserve := fun _ => Except.toOption <$> tryFixed capacity state
    release := fun _ _ => releaseFixed state
  }
  pure (some (Supplier.custom "Fixed" callbacks (some capacity)))

/-- Build a tuner whose four work kinds use independently bounded suppliers. -/
def fixedSizeTuner
    (workflowSlots activitySlots localActivitySlots nexusSlots : Nat) :
    IO (Option Tuner) := do
  let some workflow ← fixed workflowSlots | return none
  let some activity ← fixed activitySlots | return none
  let some localActivity ← fixed localActivitySlots | return none
  let some nexus ← fixed nexusSlots | return none
  pure (some { workflow, activity, localActivity, nexus })

structure ResourceOptions where
  minimumSlots : Nat
  maximumSlots : Nat
  rampThrottleMilliseconds : Nat := 0
  targetCpuUsage : Float
  targetMemoryUsage : Float

structure ResourceEffects where
  cpuUsage : IO Float
  memoryUsage : IO Float
  nowMilliseconds : IO Nat := IO.monoMsNow
  /-- Retry delay; custom implementations must return when canceled. -/
  sleepMilliseconds : Nat → Grpc.Cancellation → IO Unit := fun milliseconds cancellation => do
    let sleeper ← (Std.Async.Sleep.mk
      (Std.Time.Millisecond.Offset.ofNat milliseconds)).block
    discard <| (Std.Async.Selectable.one #[
      Std.Async.Selectable.case sleeper.selector fun _ => pure (),
      Std.Async.Selectable.case cancellation.selector fun _ => pure ()
    ]).block

private structure ResourceState where
  nextId : Nat := 1
  issued : Nat := 0
  lastIssuedAt : Option Nat := none

private def validFraction (value : Float) : Bool :=
  value.isFinite && value >= 0.0 && value <= 1.0

private def tryResource
    (options : ResourceOptions) (effects : ResourceEffects)
    (state : Std.Mutex ResourceState) : IO (Option Permit) := do
  let now ← effects.nowMilliseconds
  let current ← state.atomically do pure (← get)
  if current.issued >= options.maximumSlots then return none
  let belowMinimum := current.issued < options.minimumSlots
  let rampReady := current.lastIssuedAt.all fun issuedAt =>
    now >= issuedAt + options.rampThrottleMilliseconds
  if !belowMinimum && !rampReady then return none
  if !belowMinimum then
    let cpu ← effects.cpuUsage
    let memory ← effects.memoryUsage
    if !cpu.isFinite || !memory.isFinite ||
        cpu > options.targetCpuUsage || memory > options.targetMemoryUsage then
      return none
  state.atomically do
    let latest ← get
    if latest.issued >= options.maximumSlots || latest.nextId != current.nextId then
      pure none
    else
      set { latest with
        nextId := latest.nextId + 1
        issued := latest.issued + 1
        lastIssuedAt := some now
      }
      pure (some { token := natToken latest.nextId })

private partial def reserveResource
    (options : ResourceOptions) (effects : ResourceEffects)
    (state : Std.Mutex ResourceState)
    (cancellation : Grpc.Cancellation) : IO (Option Permit) := do
  if ← cancellation.isCancelled then return none
  let attempt ← tryResource options effects state
  if attempt.isSome then return attempt
  effects.sleepMilliseconds 10 cancellation
  reserveResource options effects state cancellation

/--
Resource-backed admission: minimum slots are unconditional; additional slots
respect CPU/memory targets, the maximum, and the per-kind ramp throttle.
-/
def resourceBased
    (options : ResourceOptions) (effects : ResourceEffects) :
    IO (Option Supplier) := do
  if options.minimumSlots > options.maximumSlots ||
      !validFraction options.targetCpuUsage ||
      !validFraction options.targetMemoryUsage then
    return none
  let state ← Std.Mutex.new ({} : ResourceState)
  let callbacks : Callbacks := {
    reserve := fun _ cancellation =>
      reserveResource options effects state cancellation
    tryReserve := fun _ => tryResource options effects state
    release := fun _ _ => state.atomically do
      let current ← get
      set { current with issued := current.issued - 1 }
  }
  pure (some (Supplier.custom "ResourceBased" callbacks
    (some options.maximumSlots)))

/-- Resource tuner defaults for Workflow Tasks and Nexus handlers. -/
def defaultWorkflowResourceOptions
    (targetCpuUsage targetMemoryUsage : Float) : ResourceOptions := {
  minimumSlots := 5
  maximumSlots := 1000
  rampThrottleMilliseconds := 0
  targetCpuUsage
  targetMemoryUsage
}

/-- Resource tuner defaults for server and Local Activity execution. -/
def defaultActivityResourceOptions
    (targetCpuUsage targetMemoryUsage : Float) : ResourceOptions := {
  minimumSlots := 1
  maximumSlots := 10000
  rampThrottleMilliseconds := 50
  targetCpuUsage
  targetMemoryUsage
}

/--
Build the standard resource-based Worker tuner. All four suppliers consult the
same resource effects, while each retains independent issuance and ramp state.
-/
def resourceBasedTuner
    (targetCpuUsage targetMemoryUsage : Float)
    (effects : ResourceEffects)
    (workflowRampThrottleMilliseconds : Nat := 0)
    (activityRampThrottleMilliseconds : Nat := 50) : IO (Option Tuner) := do
  let workflowOptions := {
    defaultWorkflowResourceOptions targetCpuUsage targetMemoryUsage with
    rampThrottleMilliseconds := workflowRampThrottleMilliseconds
  }
  let activityOptions := {
    defaultActivityResourceOptions targetCpuUsage targetMemoryUsage with
    rampThrottleMilliseconds := activityRampThrottleMilliseconds
  }
  let some workflow ← resourceBased workflowOptions effects | return none
  let some activity ← resourceBased activityOptions effects | return none
  let some localActivity ← resourceBased activityOptions effects | return none
  let some nexus ← resourceBased workflowOptions effects | return none
  pure (some { workflow, activity, localActivity, nexus })

end Temporal.Worker.SlotSupplier
