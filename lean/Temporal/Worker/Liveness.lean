module

public import Grpc.Cancellation
public import Temporal.Proto.WorkerWire
public import Std.Sync.Mutex

public section

/-!
# Activity heartbeat and cancellation owner

Temporal Activity heartbeats are user-driven. An Activity which never records
a heartbeat must not acquire artificial liveness from its Worker. This owner
therefore sends nothing until the Activity records details, sends the first
record immediately, and coalesces later records to the latest value while the
per-task throttle interval is active.

The same owner observes heartbeat cancellation responses, local heartbeat
timeouts, and Worker shutdown. It signals the exact Activity-body cancellation
token and then joins that body without choosing its application result for it:
after a cancellation notification, an Activity may still complete, fail, or
explicitly acknowledge cancellation.
-/

namespace Temporal.Worker.Liveness

abbrev HeartbeatResponse :=
  _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse

/-- The default aggregation interval when no heartbeat timeout is configured. -/
def defaultHeartbeatThrottleMilliseconds : Nat := 30_000

/-- A Worker never aggregates user heartbeats for longer than this interval. -/
def maximumHeartbeatThrottleMilliseconds : Nat := 60_000

/--
Grace added to local Activity timers so the server remains the authoritative
timeout owner instead of racing an SDK-side cancellation at the same instant.
-/
def defaultLocalActivityTimeoutBufferMilliseconds : Nat := 5_000

/--
Temporal Core's aggregation rule: 80% of a positive heartbeat timeout,
capped by the Worker maximum; absent and zero timeouts use the Worker default.
-/
def heartbeatThrottleMilliseconds
    (heartbeatTimeoutMilliseconds : Option Nat)
    (defaultMilliseconds : Nat := defaultHeartbeatThrottleMilliseconds)
    (maximumMilliseconds : Nat := maximumHeartbeatThrottleMilliseconds) : Nat :=
  min maximumMilliseconds <| match heartbeatTimeoutMilliseconds with
  | none | some 0 => defaultMilliseconds
  | some timeout => timeout * 4 / 5

/-- A heartbeat RPC failure which changes Activity ownership. -/
inductive HeartbeatFailure where
  /-- The server no longer owns this Activity task token. -/
  | notFound
  /-- A reportable transport/application failure; the Activity keeps running. -/
  | other (detail : String)
deriving BEq, DecidableEq, Repr

/-- The first external reason delivered to one Activity body. -/
inductive CancellationReason where
  | serverCancelled
  | serverReset
  | serverPaused
  | notFound
  | timedOut
  | workerShutdown
deriving BEq, DecidableEq, Repr

namespace CancellationReason

def isServerControl : CancellationReason → Bool
  | .serverCancelled | .serverReset | .serverPaused => true
  | .notFound | .timedOut | .workerShutdown => false

def suppressesSettlement : CancellationReason → Bool
  | .notFound | .timedOut => true
  | _ => false

end CancellationReason

/--
Cancellation evidence delivered to an Activity. `primary` follows Temporal's
cancel > reset > pause precedence, while the individual response flags remain
available to application code which needs the complete server notification.
-/
structure CancellationInfo where
  primary : CancellationReason
  cancelRequested : Bool := false
  activityPaused : Bool := false
  activityReset : Bool := false
deriving BEq, DecidableEq, Repr

/--
The body result plus the heartbeat evidence retained by its owner. `latest`
tracks the latest user record independently of whether it reached the server;
`pending` is the latest record not yet sent and is used to flush cancellation
details before a legal canceled response.
-/
structure Settlement (Details Error Value : Type) where
  body : Except Error Value
  interruption : Option CancellationInfo
  /-- The server no longer owns the task token, so no terminal RPC is legal. -/
  suppressSettlement : Bool := false
  latest : Option Details
  pending : Option Details

/-- Failures of local task/timer ownership, not ordinary heartbeat RPC errors. -/
inductive Error where
  | allocation
  | clock
  | timer
  | bodyJoin
  | supervisorException
deriving BEq, DecidableEq, Repr

/--
Replaceable clock, timer, and reporting seams for deterministic tests. A
custom sleep must return when its cancellation is signaled; the timer owner
joins that exact action before returning from a competing event.
-/
structure Effects where
  nowMilliseconds : IO Nat := IO.monoMsNow
  sleepMilliseconds : Nat → Grpc.Cancellation → IO Unit := fun milliseconds cancellation => do
    let sleeper ← (Std.Async.Sleep.mk
      (Std.Time.Millisecond.Offset.ofNat milliseconds)).block
    discard <| (Std.Async.Selectable.one #[
      Std.Async.Selectable.case sleeper.selector fun _ => pure (),
      Std.Async.Selectable.case cancellation.selector fun _ => pure ()
    ]).block
  reportHeartbeatFailure : String → IO Unit := fun detail => do
    try IO.eprintln detail catch _ => pure ()
  /-- Post-allocation seam; production leaves this as the no-op default. -/
  beforeSupervise : IO Unit := pure ()
  /-- Read-only waits for cancellation and physical body task completion. -/
  observeBody : (waitCancelled waitFinished : IO Unit) → IO Unit := fun _ _ => pure ()
  /-- After the timer wins against an in-flight report, before latching timeout. -/
  beforeInFlightTimeout : IO Unit := pure ()

private structure State (Details : Type) where
  wake : Grpc.Cancellation
  /-- The first record is retained separately so a rapid successor cannot replace it. -/
  immediate : Option Details := none
  /-- Latest record after the first, coalesced while a send is in flight/throttled. -/
  pending : Option Details := none
  latest : Option Details := none
  recordingStarted : Bool := false
  interruption : Option CancellationInfo := none
  suppressSettlement : Bool := false
  heartbeatOwnerStopped : Bool := false
  closed : Bool := false

private def State.stopsHeartbeatOwner (state : State Details) : Bool :=
  state.heartbeatOwnerStopped

private structure Snapshot (Details : Type) where
  interruption : Option CancellationInfo
  suppressSettlement : Bool
  latest : Option Details
  pending : Option Details

private abbrev BodyTask (ε α : Type) :=
  Task (Except IO.Error (Except ε α))

private def record
    (state : Std.Mutex (State Details)) (details : Details) : IO Bool := do
  let replacement ← Grpc.Cancellation.create
  let wake? ← state.atomically do
    let current ← get
    if current.closed || current.stopsHeartbeatOwner then
      pure none
    else
      let next := if current.recordingStarted then
        { current with
          wake := replacement
          pending := some details
          latest := some details }
      else
        { current with
          wake := replacement
          immediate := some details
          latest := some details
          recordingStarted := true }
      set next
      pure (some current.wake)
  match wake? with
  | none => pure false
  | some wake =>
      wake.cancel
      pure true

private def interruption?
    (state : Std.Mutex (State Details)) : IO (Option CancellationInfo) :=
  state.atomically do pure (← get).interruption

private inductive LatchResult where
  | closed
  | first
  | subsequent

private def latchInterruption
    (state : Std.Mutex (State Details))
    (info : CancellationInfo) : IO LatchResult :=
  state.atomically do
    let current ← get
    let isNotFound := info.primary == CancellationReason.notFound
    if current.closed && !isNotFound then
      pure .closed
    else
      let isFirst := current.interruption.isNone
      set { current with
        interruption := current.interruption.orElse fun _ => some info
        suppressSettlement := current.suppressSettlement ||
          info.primary.suppressesSettlement
        heartbeatOwnerStopped := current.heartbeatOwnerStopped ||
          info.primary.suppressesSettlement ||
          info.primary == CancellationReason.workerShutdown }
      pure (if current.closed then .closed else if isFirst then .first else .subsequent)

private structure WorkObservation (Details : Type) where
  wake : Grpc.Cancellation
  details : Option Details
  hasPending : Bool
  stopped : Bool

/--
Atomically pair work selection with the exact wake generation which follows
it. A record before this transaction is returned as work; a record after it
cancels the returned wake, so no first heartbeat can be lost between a take
and a subscription.
-/
private def takeReady
    (state : Std.Mutex (State Details)) (pendingIsDue : Bool) :
    IO (WorkObservation Details) :=
  state.atomically do
    let current ← get
    if current.closed || current.stopsHeartbeatOwner then
      pure {
        wake := current.wake
        details := none
        hasPending := current.pending.isSome
        stopped := true
      }
    else
      match current.immediate with
      | some details =>
          set { current with immediate := none }
          pure {
            wake := current.wake
            details := some details
            hasPending := current.pending.isSome
            stopped := false
          }
      | none =>
          if pendingIsDue then
            set { current with pending := none }
            pure {
              wake := current.wake
              details := current.pending
              hasPending := false
              stopped := false
            }
          else
            pure {
              wake := current.wake
              details := none
              hasPending := current.pending.isSome
              stopped := false
            }

/--
Claim an accepted first record when the body returned before the actor could
start its immediate report. Later coalesced records remain pending and are
dropped or attached according to the body's terminal status.
-/
private def takeClosingImmediate
    (state : Std.Mutex (State Details)) : IO (Option Details) :=
  state.atomically do
    let current ← get
    set { current with immediate := none }
    pure current.immediate

private def closeState
    (state : Std.Mutex (State Details)) : IO (Snapshot Details) := do
  let replacement ← Grpc.Cancellation.create
  let (wake, snapshot) ← state.atomically do
    let current ← get
    let latestPending := current.pending.orElse fun _ => current.immediate
    set { current with
      wake := replacement
      immediate := none
      pending := none
      closed := true }
    pure (current.wake, {
      interruption := current.interruption
      suppressSettlement := current.suppressSettlement
      latest := current.latest
      pending := latestPending
    })
  wake.cancel
  pure snapshot

private def joinBody (task : BodyTask ε α) :
    IO (Except Error (Except ε α)) := do
  match ← IO.wait task with
  | .ok result => pure (.ok result)
  | .error _ => pure (.error .bodyJoin)

private def cancelAndJoin
    (cancellation : Grpc.Cancellation) (task : BodyTask ε α) :
    IO (Except Error Unit) := do
  cancellation.cancel
  match ← joinBody task with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

private def settleBody
    (state : Std.Mutex (State Details))
    (task : BodyTask BodyError Value) :
    IO (Except Error (Settlement Details BodyError Value)) := do
  let body ← match ← joinBody task with
    | .ok body => pure body
    | .error error => return .error error
  let snapshot ← closeState state
  pure (.ok {
    body
    interruption := snapshot.interruption
    suppressSettlement := snapshot.suppressSettlement
    latest := snapshot.latest
    pending := snapshot.pending
  })

private inductive WaitEvent where
  | recorded
  | serverCancelled
  | shutdown
  | bodySettled
  | timer
deriving BEq

private def waitEvent
    (effects : Effects)
    (wake shutdown bodySettled : Grpc.Cancellation)
    (serverCancellation : Option Grpc.Cancellation)
    (milliseconds : Option Nat)
    (onTimer : IO Unit := pure ()) : IO (Except Error WaitEvent) := do
  let selected : Except IO.Error WaitEvent ← try
    let choices := #[
      Std.Async.Selectable.case bodySettled.selector fun _ =>
        pure WaitEvent.bodySettled,
      Std.Async.Selectable.case shutdown.selector fun _ =>
        pure WaitEvent.shutdown,
      Std.Async.Selectable.case wake.selector fun _ =>
        pure WaitEvent.recorded
    ]
    let choices := match serverCancellation with
      | none => choices
      | some cancellation => choices.push <|
          Std.Async.Selectable.case cancellation.selector fun _ =>
            pure WaitEvent.serverCancelled
    match milliseconds with
    | none =>
        pure (Except.ok (← (Std.Async.Selectable.one choices).block))
    | some delay =>
        let timerCancellation ← Grpc.Cancellation.create
        let timerDone ← Grpc.Cancellation.create
        let timerTask ← IO.asTask
          (try effects.sleepMilliseconds delay timerCancellation
           finally timerDone.cancel)
          Task.Priority.dedicated
        let event? : Except IO.Error WaitEvent ← try
          pure (Except.ok (← (Std.Async.Selectable.one
            (choices.push <| Std.Async.Selectable.case timerDone.selector fun _ =>
              pure WaitEvent.timer)).block))
        catch error =>
          pure (Except.error error)
        match event? with
        | .error error =>
          timerCancellation.cancel
          discard <| IO.wait timerTask
          pure (Except.error error)
        | .ok event =>
          if event == .timer then
            match ← IO.wait timerTask with
            | .ok _ =>
                onTimer
                pure (Except.ok event)
            | .error error => pure (Except.error error)
          else
            timerCancellation.cancel
            discard <| IO.wait timerTask
            pure (Except.ok event)
  catch error =>
    pure (Except.error error)
  match selected with
  | .ok event => pure (.ok event)
  | .error _ => pure (.error .timer)

private def reportFailure (effects : Effects) (detail : String) : IO Unit := do
  try effects.reportHeartbeatFailure detail catch _ => pure ()

/--
Close a completed body without forgetting that its final in-flight heartbeat
proved the server no longer owns the task token. Successful control responses
arriving after body completion do not override the body's terminal choice.
-/
private def settleAfterClosingHeartbeat
    (effects : Effects)
    (state : Std.Mutex (State Details))
    (task : BodyTask BodyError Value)
    (response : Except HeartbeatFailure HeartbeatResponse) :
    IO (Except Error (Settlement Details BodyError Value)) := do
  let settled ← settleBody state task
  match settled with
  | .error error => pure (.error error)
  | .ok settlement =>
      match response with
      | .error .notFound =>
          pure (.ok {
            settlement with
            interruption := settlement.interruption.orElse fun _ =>
              some { primary := .notFound }
            suppressSettlement := true
          })
      | .error (.other detail) =>
          reportFailure effects
            s!"could not record final Temporal Activity heartbeat: {detail}"
          pure (.ok settlement)
      | .ok _ => pure (.ok settlement)

private def responseInterruption?
    (response : HeartbeatResponse) : Option CancellationInfo :=
  let primary := if response.cancel_requested then
      some CancellationReason.serverCancelled
    else if response.activity_reset then
      some CancellationReason.serverReset
    else if response.activity_paused then
      some CancellationReason.serverPaused
    else
      none
  primary.map fun primary => {
    primary
    cancelRequested := response.cancel_requested
    activityPaused := response.activity_paused
    activityReset := response.activity_reset
  }

private def signalInterruption
    (state : Std.Mutex (State Details))
    (bodyCancellation : Grpc.Cancellation)
    (info : CancellationInfo) : IO Unit := do
  if let .first ← latchInterruption state info then bodyCancellation.cancel

private def primaryInterruption
    (state : Std.Mutex (State Details))
    (bodyCancellation : Grpc.Cancellation)
    (reason : CancellationReason) : IO Unit :=
  signalInterruption state bodyCancellation { primary := reason }

private def timeoutDeadline
    (started bufferMilliseconds : Nat)
    (timeoutMilliseconds : Option Nat) : Option Nat :=
  timeoutMilliseconds.map fun timeout => started + timeout + bufferMilliseconds

private def earliestDelay
    (now : Nat) (left right : Option Nat) : Option Nat :=
  match left.map (·.sub now), right.map (·.sub now) with
  | some left, some right => some (min left right)
  | some value, none | none, some value => some value
  | none, none => none

private abbrev HeartbeatTask :=
  Task (Except IO.Error (Except HeartbeatFailure HeartbeatResponse))

private def joinHeartbeat (task : HeartbeatTask) :
    IO (Except HeartbeatFailure HeartbeatResponse) := do
  match ← IO.wait task with
  | .ok response => pure response
  | .error _ => pure (.error (.other "the Activity heartbeat callback threw"))

/-- Even when supervision fails, a completed body is owed its accepted first
report. Only a closing NOT_FOUND can suppress its chosen settlement. -/
private def settleCompletedBody
    (effects : Effects)
    (state : Std.Mutex (State Details))
    (sendHeartbeat : Details → IO (Except HeartbeatFailure HeartbeatResponse))
    (task : BodyTask BodyError Value)
    (inFlight : Option HeartbeatTask) :
    IO (Except Error (Settlement Details BodyError Value)) := do
  if let some report := inFlight then
    return ← settleAfterClosingHeartbeat effects state task (← joinHeartbeat report)
  if let some details ← takeClosingImmediate state then
    let response : Except HeartbeatFailure HeartbeatResponse ← try
      sendHeartbeat details
    catch _ =>
      pure (.error (.other "the Activity heartbeat callback threw"))
    return ← settleAfterClosingHeartbeat effects state task response
  settleBody state task

private partial def supervise
    (effects : Effects)
    (shutdown bodySettled bodyCancellation : Grpc.Cancellation)
    (serverCancellation : Option Grpc.Cancellation)
    (state : Std.Mutex (State Details))
    (sendHeartbeat : Details → IO (Except HeartbeatFailure HeartbeatResponse))
    (task : BodyTask BodyError Value)
    (heartbeatTimeoutMilliseconds : Option Nat)
    (localTimeoutBufferMilliseconds : Nat)
    (throttleMilliseconds : Nat)
    (heartbeatDeadline : Option Nat)
    (startToCloseDeadline : Option Nat)
    (lastSendStarted : Option Nat := none) :
    IO (Except Error (Settlement Details BodyError Value)) := do
  let settleCompleted := settleCompletedBody effects state sendHeartbeat task
  -- Closure and timeout compete in the same transaction. Only a timeout
  -- accepted while the body was live can retire the report unobserved.
  let settleTimeout (inFlight : Option HeartbeatTask) := do
    match ← latchInterruption state { primary := .timedOut } with
    | .closed => return ← settleCompleted inFlight
    | .first => bodyCancellation.cancel
    | .subsequent => pure ()
    if let some report := inFlight then discard <| IO.wait report
    bodySettled.wait
    settleBody state task
  let (closed, stopped) ← state.atomically do
    let current ← get
    pure (current.closed, current.stopsHeartbeatOwner)
  if closed then return ← settleCompleted none
  if stopped then
    bodySettled.wait
    return ← settleBody state task
  if let some cancellation := serverCancellation then
    if ← cancellation.isCancelled then
      primaryInterruption state bodyCancellation .serverCancelled
      bodySettled.wait
      return ← settleBody state task
  if ← shutdown.isCancelled then
    primaryInterruption state bodyCancellation .workerShutdown
    bodySettled.wait
    return ← settleBody state task

  let now ← try effects.nowMilliseconds catch _ => return .error .clock
  if heartbeatDeadline.any (now >= ·) ||
      startToCloseDeadline.any (now >= ·) then
    return ← settleTimeout none

  let due := match lastSendStarted with
    | none => true
    | some started => now >= started + throttleMilliseconds
  let work ← takeReady state due
  if work.stopped then
    -- The body can close between the initial check and takeReady, including
    -- during the clock read. Its accepted first heartbeat is still owed.
    bodySettled.wait
    return ← settleCompleted none
  match work.details with
  | some details =>
      let sendDone ← Grpc.Cancellation.create
      let sendTask? : Except IO.Error HeartbeatTask ← try
        let sendTask ← IO.asTask (sendHeartbeat details) Task.Priority.dedicated
        BaseIO.chainTask sendTask fun _ => sendDone.cancel
        pure (Except.ok sendTask)
      catch error =>
        pure (Except.error error)
      let .ok sendTask := sendTask?
        | return (Except.error Error.allocation)
      -- Token loss must survive both timer cleanup and any later clock failure.
      let joinReport := do
        let response ← joinHeartbeat sendTask
        if let .error .notFound := response then
          primaryInterruption state bodyCancellation .notFound
        pure response
      let timeoutDelay := earliestDelay now heartbeatDeadline startToCloseDeadline
      let event ← waitEvent effects sendDone shutdown bodySettled
        serverCancellation timeoutDelay effects.beforeInFlightTimeout
      match event with
      | .error error =>
          if ← state.atomically do pure (← get).closed then
            return ← settleCompleted (some sendTask)
          if !(← IO.hasFinished sendTask) then IO.cancel sendTask
          if let .error .notFound ← joinReport then return ← settleBody state task
          return .error error
      | .ok .bodySettled =>
          return ← settleCompleted (some sendTask)
      | .ok .shutdown | .ok .serverCancelled =>
          let reason := if event matches .ok .shutdown then
            CancellationReason.workerShutdown else .serverCancelled
          primaryInterruption state bodyCancellation reason
          discard joinReport
          bodySettled.wait
          return ← settleBody state task
      | .ok .timer =>
          return ← settleTimeout (some sendTask)
      | .ok .recorded =>
          let response ← joinReport
          if let .error .notFound := response then return ← settleBody state task
          -- Completion/shutdown which linearized with the RPC response wins
          -- before that response can publish a cancellation notification.
          -- Token loss is ownership evidence, not a cancellation choice.
          if ← state.atomically do pure (← get).closed then
            return ← settleAfterClosingHeartbeat effects state task response
          if ← shutdown.isCancelled then
            primaryInterruption state bodyCancellation .workerShutdown
            bodySettled.wait
            return ← settleBody state task
          let after ← try effects.nowMilliseconds catch _ => return .error .clock
          -- Core treats completion of every report attempt as local liveness,
          -- including an ordinary reportable RPC error. NOT_FOUND immediately
          -- transfers ownership instead.
          let nextDeadline := timeoutDeadline after
            localTimeoutBufferMilliseconds heartbeatTimeoutMilliseconds
          match response with
          | .error .notFound => pure ()
          | .error (.other detail) =>
              reportFailure effects
                s!"could not record Temporal Activity heartbeat: {detail}"
          | .ok response =>
              if let some info := responseInterruption? response then
                signalInterruption state bodyCancellation info
          supervise effects shutdown bodySettled bodyCancellation
            serverCancellation state
            sendHeartbeat task heartbeatTimeoutMilliseconds
            localTimeoutBufferMilliseconds throttleMilliseconds nextDeadline
            startToCloseDeadline (some now)
  | none =>
      let throttleDelay := if work.hasPending then
        lastSendStarted.map fun started => (started + throttleMilliseconds).sub now
      else none
      let timeoutDelay := earliestDelay now heartbeatDeadline startToCloseDeadline
      let delay := match throttleDelay, timeoutDelay with
        | some left, some right => some (min left right)
        | some value, none | none, some value => some value
        | none, none => none
      match ← waitEvent effects work.wake shutdown bodySettled
          serverCancellation delay with
      | .error error => return .error error
      | .ok _ =>
          supervise effects shutdown bodySettled bodyCancellation
            serverCancellation state
            sendHeartbeat task heartbeatTimeoutMilliseconds
            localTimeoutBufferMilliseconds throttleMilliseconds heartbeatDeadline
            startToCloseDeadline lastSendStarted

/--
Start and own one cooperative Activity body. `recordHeartbeat` only publishes
the latest user-provided details to this owner; it never performs the RPC on
the Activity body's stack. `cancellationInfo` exposes the first interruption
without transferring ownership of its token.
-/
def execute
    (shutdown : Grpc.Cancellation)
    (sendHeartbeat : Details → IO (Except HeartbeatFailure HeartbeatResponse))
    (body :
      (Details → IO Bool) →
      IO (Option CancellationInfo) →
      Grpc.Cancellation → IO (Except BodyError Value))
    (effects : Effects := {})
    (serverCancellation : Option Grpc.Cancellation := none)
    (heartbeatTimeoutMilliseconds : Option Nat := none)
    (startToCloseTimeoutMilliseconds : Option Nat := none)
    (localTimeoutBufferMilliseconds : Nat :=
      defaultLocalActivityTimeoutBufferMilliseconds)
    (defaultThrottleMilliseconds : Nat :=
      defaultHeartbeatThrottleMilliseconds)
    (maximumThrottleMilliseconds : Nat :=
      maximumHeartbeatThrottleMilliseconds)
    (startToCloseDeadlineMilliseconds : Option Nat := none) :
    IO (Except Error (Settlement Details BodyError Value)) := do
  let allocated : Except IO.Error
      (Grpc.Cancellation × Grpc.Cancellation × Std.Mutex (State Details) ×
        BodyTask BodyError Value) ← try
    let bodyCancellation ← Grpc.Cancellation.create
    let bodySettled ← Grpc.Cancellation.create
    let wake ← Grpc.Cancellation.create
    let state ← Std.Mutex.new ({ wake } : State Details)
    let task ← IO.asTask (do
      try
        body (record state) (interruption? state) bodyCancellation
      finally
        -- Both timeout paths latch under this mutex. Publish closure before
        -- the task can finish, even when the body throws.
        state.atomically do
          modify fun current => { current with closed := true }
        bodySettled.cancel) Task.Priority.dedicated
    pure (Except.ok (bodyCancellation, bodySettled, state, task))
  catch error =>
    pure (Except.error error)
  match allocated with
  | .error _ => pure (.error .allocation)
  | .ok (bodyCancellation, bodySettled, state, task) =>
      let supervised ← try
        effects.observeBody bodyCancellation.wait (discard <| IO.wait task)
        effects.beforeSupervise
        let started ← effects.nowMilliseconds
        let heartbeatDeadline := timeoutDeadline started
          localTimeoutBufferMilliseconds heartbeatTimeoutMilliseconds
        let startToCloseDeadline := match startToCloseDeadlineMilliseconds with
          | some deadline => some (deadline + localTimeoutBufferMilliseconds)
          | none => timeoutDeadline started localTimeoutBufferMilliseconds
              startToCloseTimeoutMilliseconds
        let throttle := heartbeatThrottleMilliseconds
          heartbeatTimeoutMilliseconds defaultThrottleMilliseconds
          maximumThrottleMilliseconds
        supervise effects shutdown bodySettled bodyCancellation
          serverCancellation state sendHeartbeat task heartbeatTimeoutMilliseconds
          localTimeoutBufferMilliseconds throttle heartbeatDeadline
          startToCloseDeadline
      catch _ =>
        pure (.error .supervisorException)
      match supervised with
      | .ok settlement => pure (.ok settlement)
      | .error ownerError =>
          -- Check closure before cancellation. A body that already finished
          -- (including pre-dispatch expiry) owns its result, while a live
          -- body stopped by this cleanup cannot mask the supervisor failure.
          if ← state.atomically do pure (← get).closed then
            return ← settleCompletedBody effects state sendHeartbeat task none
          let joined : Except Error Unit ← try
            cancelAndJoin bodyCancellation task
          catch _ =>
            pure (.error .bodyJoin)
          discard <| closeState state
          match joined with
          | .ok () => pure (.error ownerError)
          | .error error => pure (.error error)

end Temporal.Worker.Liveness
