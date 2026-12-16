module

import all Temporal.Worker.SlotSupplier

namespace Temporal.Test.SlotSupplier

open Temporal.Worker.SlotSupplier

private def fail (detail : String) : IO α := throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def context (kind : Kind := .activity) : ReservationContext := {
  kind
  taskQueue := "queue-1"
  workerIdentity := "worker-1"
}

private def testFixedCapacityAndCancellation : IO Unit := do
  let some supplier ← fixed 2 | fail "fixed supplier rejected positive capacity"
  expect (supplier.kind == "Fixed") "fixed supplier changed its kind"
  let some first ← supplier.tryReserve context
    | fail "fixed supplier rejected its first slot"
  let some second ← supplier.tryReserve context
    | fail "fixed supplier rejected its second slot"
  expect ((← supplier.tryReserve context).isNone)
    "fixed supplier exceeded its capacity"
  let cancellation ← Grpc.Cancellation.create
  let blocked ← IO.asTask (supplier.reserve context cancellation)
    Task.Priority.dedicated
  IO.sleep 10
  cancellation.cancel
  match ← IO.wait blocked with
  | .ok none => pure ()
  | .ok (some _) => fail "canceled fixed reservation acquired a slot"
  | .error _ => fail "canceled fixed reservation raised"
  expect (← first.release) "fixed slot was not released"
  expect (!(← first.release)) "fixed slot was released twice"
  let some replacement ← supplier.tryReserve context
    | fail "released fixed capacity was not reusable"
  discard <| replacement.release
  discard <| second.release

private def testReleaseBeforeSubscription : IO Unit := do
  let state ← Std.Mutex.new ({ wake := ← Grpc.Cancellation.create } : FixedState)
  let .ok _ ← tryFixed 1 state | fail "first reservation failed"
  let .error wake ← tryFixed 1 state | fail "second reservation exceeded capacity"
  -- Force the release between the failed attempt and installing its selector.
  releaseFixed state
  expect (← wake.isCancelled) "reservation subscribed to the wrong wake generation"
  let .ok _ ← tryFixed 1 state | fail "woken waiter found no available capacity"
  releaseFixed state

private def testCustomLifecycleIsExactlyOnce : IO Unit := do
  let marks ← IO.mkRef (#[] : Array SlotInfo)
  let releases ← IO.mkRef (#[] : Array (Option SlotInfo))
  let supplier := Supplier.custom "Custom" {
    reserve := fun _ _ => pure (some { token := "custom".toUTF8 })
    tryReserve := fun _ => pure (some { token := "custom".toUTF8 })
    markUsed := fun _ info => marks.modify (·.push info)
    release := fun _ info => releases.modify (·.push info)
  }
  let some lease ← supplier.tryReserve (context .workflow)
    | fail "custom supplier rejected its permit"
  let info : SlotInfo := { typeName := "ExampleWorkflow", runId := "run-1" }
  expect (← lease.markUsed info) "custom permit was not marked used"
  expect (!(← lease.markUsed { typeName := "other" }))
    "custom permit was marked used twice"
  expect (← lease.release) "custom permit was not released"
  expect (!(← lease.release)) "custom permit was released twice"
  expect ((← marks.get) == #[info])
    "custom mark-used metadata changed"
  expect ((← releases.get) == #[some info])
    "custom release did not retain mark-used metadata"
  expect (!(← lease.markUsed info)) "released custom permit was marked used"

private def testResourceThresholdsAndMinimum : IO Unit := do
  let cpu ← IO.mkRef 0.9
  let memory ← IO.mkRef 0.9
  let some supplier ← resourceBased {
      minimumSlots := 1
      maximumSlots := 3
      targetCpuUsage := 0.5
      targetMemoryUsage := 0.5
    } {
      cpuUsage := cpu.get
      memoryUsage := memory.get
    }
    | fail "resource supplier rejected valid options"
  expect (supplier.kind == "ResourceBased")
    "resource supplier changed its kind"
  let some minimum ← supplier.tryReserve context
    | fail "resource supplier did not guarantee its minimum"
  expect ((← supplier.tryReserve context).isNone)
    "resource supplier ignored high utilization above its minimum"
  cpu.set 0.2
  memory.set 0.3
  let some additional ← supplier.tryReserve context
    | fail "resource supplier rejected capacity below its targets"
  discard <| minimum.release
  discard <| additional.release
  let invalid ← resourceBased {
    minimumSlots := 2
    maximumSlots := 1
    targetCpuUsage := 0.5
    targetMemoryUsage := 0.5
  } { cpuUsage := cpu.get, memoryUsage := memory.get }
  expect invalid.isNone "resource supplier accepted inverted bounds"

private def testResourceZeroMinimum : IO Unit := do
  let cpu ← IO.mkRef 0.9
  let memory ← IO.mkRef 0.9
  let some supplier ← resourceBased {
      minimumSlots := 0
      maximumSlots := 2
      targetCpuUsage := 0.5
      targetMemoryUsage := 0.5
    } {
      cpuUsage := cpu.get
      memoryUsage := memory.get
    }
    | fail "resource supplier rejected a zero minimum"
  expect ((← supplier.tryReserve context).isNone)
    "zero-minimum resource supplier bypassed utilization checks"
  cpu.set 0.2
  memory.set 0.3
  let some admitted ← supplier.tryReserve context
    | fail "zero-minimum resource supplier rejected healthy utilization"
  discard <| admitted.release

private def testFixedSizeTuner : IO Unit := do
  let some tuner ← fixedSizeTuner 2 3 4 5
    | fail "fixed-size tuner rejected positive capacities"
  expect (tuner.workflow.maximumSlots == some 2 &&
      tuner.activity.maximumSlots == some 3 &&
      tuner.localActivity.maximumSlots == some 4 &&
      tuner.nexus.maximumSlots == some 5)
    "fixed-size tuner changed its per-kind capacities"
  expect ((← fixedSizeTuner 1 0 1 1).isNone)
    "fixed-size tuner accepted an unusable work-kind capacity"

private def testResourceReservationCancellation : IO Unit := do
  let sleeping ← Grpc.Cancellation.create
  let some supplier ← resourceBased {
      minimumSlots := 0
      maximumSlots := 1
      targetCpuUsage := 0.5
      targetMemoryUsage := 0.5
    } {
      cpuUsage := pure 0.9
      memoryUsage := pure 0.9
      sleepMilliseconds := fun _ cancellation => do
        sleeping.cancel
        Grpc.Cancellation.wait cancellation
    }
    | fail "resource supplier rejected cancellation test options"
  let cancellation ← Grpc.Cancellation.create
  let blocked ← IO.asTask (supplier.reserve context cancellation)
    Task.Priority.dedicated
  Grpc.Cancellation.wait sleeping
  cancellation.cancel
  match ← IO.wait blocked with
  | .ok none => pure ()
  | .ok (some _) => fail "canceled resource reservation acquired a slot"
  | .error _ => fail "canceled resource reservation raised"

private def testResourceBasedTuner : IO Unit := do
  let cpu ← IO.mkRef 0.9
  let memory ← IO.mkRef 0.9
  let effects : ResourceEffects := {
    cpuUsage := cpu.get
    memoryUsage := memory.get
  }
  let some tuner ← resourceBasedTuner 0.5 0.5 effects
    | fail "resource tuner rejected valid targets"
  expect (tuner.workflow.maximumSlots == some 1000 &&
      tuner.nexus.maximumSlots == some 1000 &&
      tuner.activity.maximumSlots == some 10000 &&
      tuner.localActivity.maximumSlots == some 10000)
    "resource tuner changed its per-kind default maxima"
  for supplier in #[tuner.workflow, tuner.nexus] do
    let leases ← IO.mkRef (#[] : Array Lease)
    for _ in [0:5] do
      let some lease ← supplier.tryReserve context
        | fail "resource tuner did not preserve the Workflow minimum"
      leases.modify (·.push lease)
    expect ((← supplier.tryReserve context).isNone)
      "resource tuner ignored pressure above a Workflow-class minimum"
    for lease in ← leases.get do
      discard <| lease.release
  let some activityMinimum ← tuner.activity.tryReserve context
    | fail "resource tuner did not preserve the Activity minimum"
  expect ((← tuner.activity.tryReserve context).isNone)
    "resource tuner ignored pressure above the Activity minimum"
  discard <| activityMinimum.release
  expect ((← resourceBasedTuner 1.1 0.5 effects).isNone)
    "resource tuner accepted an invalid shared target"

def run : IO Unit := do
  testFixedCapacityAndCancellation
  testReleaseBeforeSubscription
  testCustomLifecycleIsExactlyOnce
  testResourceThresholdsAndMinimum
  testResourceZeroMinimum
  testFixedSizeTuner
  testResourceReservationCancellation
  testResourceBasedTuner
  IO.println "Temporal Worker slot supplier tests passed"

end Temporal.Test.SlotSupplier

public def main : IO Unit := Temporal.Test.SlotSupplier.run
