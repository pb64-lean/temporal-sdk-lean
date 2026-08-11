import Temporal.Client.Client

namespace Temporal.Test.ScheduleClient

open Temporal
open Temporal.Client

private def fail (detail : String) : IO α := throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private structure Captured where
  creates : Array Temporal.WorkflowClient.CreateScheduleRequest := #[]
  describes : Array Temporal.WorkflowClient.DescribeScheduleRequest := #[]
  updates : Array Temporal.WorkflowClient.UpdateScheduleRequest := #[]
  patches : Array Temporal.WorkflowClient.PatchScheduleRequest := #[]
  deletes : Array Temporal.WorkflowClient.DeleteScheduleRequest := #[]
  lists : Array Temporal.WorkflowClient.ListSchedulesRequest := #[]

private def unavailable : IO (Except Temporal.WorkflowClient.Error α) :=
  pure (.error (.transport .channelClosed))

private def service
    (captured : IO.Ref Captured)
    (listPages : IO.Ref (List Temporal.WorkflowClient.ListSchedulesResponse)) :
    Temporal.WorkflowClient.Service := {
  start := fun _ => unavailable
  describe := fun _ => unavailable
  requestCancel := fun _ => unavailable
  getClosePage := fun _ _ => unavailable
  createSchedule := fun _ request => do
    captured.modify fun state => { state with creates := state.creates.push request }
    pure (.ok { conflict_token := "create-token".toUTF8 })
  describeSchedule := fun _ request => do
    captured.modify fun state => {
      state with describes := state.describes.push request
    }
    pure (.ok { schedule := some {}, conflict_token := "update-token".toUTF8 })
  updateSchedule := fun _ request => do
    captured.modify fun state => { state with updates := state.updates.push request }
    pure (.ok ())
  patchSchedule := fun _ request => do
    captured.modify fun state => { state with patches := state.patches.push request }
    pure (.ok ())
  deleteSchedule := fun _ request => do
    captured.modify fun state => { state with deletes := state.deletes.push request }
    pure (.ok ())
  listSchedules := fun _ request => do
    captured.modify fun state => { state with lists := state.lists.push request }
    match ← listPages.get with
    | [] => fail "fake Schedule service ran out of pages"
    | page :: rest =>
        listPages.set rest
        pure (.ok page)
}

private def client
    (captured : IO.Ref Captured)
    (listPages : IO.Ref (List Temporal.WorkflowClient.ListSchedulesResponse))
    (ids : IO.Ref (List String)) : IO Temporal.Client.Client := do
  match Temporal.Client.Client.ofService (service captured listPages) {
      temporalNamespace := "payments"
      defaultTaskQueue := "payments-default"
      identity := "lean-schedule@test"
    } {
      next := do
        match ← ids.get with
        | [] => pure ""
        | id :: rest => ids.set rest; pure id
    } with
  | .ok client => pure client
  | .error error => fail s!"Schedule client construction failed: {repr error}"

private def entry (id : String) : ScheduleListEntry := { schedule_id := id }

private def testLifecycleAndPagination : IO Unit := do
  let captured ← IO.mkRef ({} : Captured)
  let pages ← IO.mkRef [
    ({ schedules := #[entry "schedule-a"], next_page_token := "next".toUTF8 } :
      Temporal.WorkflowClient.ListSchedulesResponse),
    ({ schedules := #[entry "schedule-b"] } :
      Temporal.WorkflowClient.ListSchedulesResponse)
  ]
  let ids ← IO.mkRef ["create-id", "update-id", "pause-id", "trigger-id",
    "backfill-id"]
  let client ← client captured pages ids
  let cancellation ← Temporal.Cancellation.create
  let created ← match ← client.createSchedule cancellation {
      scheduleId := "billing-daily"
      schedule := {}
      initialPatch := some { pause := "created paused" }
      memo := some {}
      searchAttributes := some {}
    } with
    | .ok created => pure created
    | .error error => fail s!"Schedule create failed: {repr error}"
  expect (created.conflictToken == "create-token".toUTF8 &&
      created.handle.scheduleId == "billing-daily")
    "Schedule create lost its handle or conflict token"
  let described ← match ← created.handle.describe cancellation with
    | .ok response => pure response
    | .error error => fail s!"Schedule describe failed: {repr error}"
  expect (described.schedule.isSome &&
      described.conflict_token == "update-token".toUTF8)
    "Schedule describe changed canonical response fields"
  match ← created.handle.update cancellation {
      schedule := {}
      conflictToken := described.conflict_token
      memo := some {}
      searchAttributes := some {}
    } with
  | .ok () => pure ()
  | .error error => fail s!"Schedule update failed: {repr error}"
  match ← created.handle.pause cancellation "maintenance" with
  | .ok () => pure ()
  | .error error => fail s!"Schedule pause failed: {repr error}"
  match ← created.handle.trigger cancellation with
  | .ok () => pure ()
  | .error error => fail s!"Schedule trigger failed: {repr error}"
  match ← created.handle.backfill cancellation #[{
      overlap_policy := .SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
    }] with
  | .ok () => pure ()
  | .error error => fail s!"Schedule backfill failed: {repr error}"
  match ← created.handle.delete cancellation with
  | .ok () => pure ()
  | .error error => fail s!"Schedule delete failed: {repr error}"
  let listed ← match ← client.listSchedules cancellation {
      query := "ScheduleId STARTS_WITH 'schedule-'"
      pageSize := 7
      maximumPages := 2
    } with
    | .ok schedules => pure schedules
    | .error error => fail s!"Schedule listing failed: {repr error}"
  expect (listed.map (·.schedule_id) == #["schedule-a", "schedule-b"])
    "Schedule listing changed page order"
  let state ← captured.get
  expect (state.creates.size == 1 && state.describes.size == 1 &&
      state.updates.size == 1 && state.patches.size == 3 &&
      state.deletes.size == 1 && state.lists.size == 2)
    "Schedule lifecycle issued the wrong RPC count"
  expect (state.creates[0]!.«namespace» == "payments" &&
      state.creates[0]!.identity == "lean-schedule@test" &&
      state.creates[0]!.request_id == "create-id" &&
      state.updates[0]!.request_id == "update-id" &&
      state.updates[0]!.conflict_token == "update-token".toUTF8)
    "Schedule create/update changed identity, request ID, or conflict token"
  expect (state.patches[0]!.patch.any (·.pause == "maintenance") &&
      state.patches[1]!.patch.any (·.trigger_immediately.isSome) &&
      state.patches[2]!.patch.any (·.backfill_request.size == 1))
    "Schedule control helpers changed canonical patch shapes"
  expect (state.lists[0]!.maximum_page_size == 7 &&
      state.lists[0]!.next_page_token.isEmpty &&
      state.lists[1]!.next_page_token == "next".toUTF8)
    "Schedule listing did not preserve its opaque continuation token"
  expect ((← ids.get).isEmpty) "Schedule mutations regenerated or skipped request IDs"

private def testValidationAndPageBound : IO Unit := do
  let captured ← IO.mkRef ({} : Captured)
  let pages ← IO.mkRef [
    ({ schedules := #[entry "only"], next_page_token := "more".toUTF8 } :
      Temporal.WorkflowClient.ListSchedulesResponse)
  ]
  let ids ← IO.mkRef ["unused"]
  let client ← client captured pages ids
  let cancellation ← Temporal.Cancellation.create
  match client.getScheduleHandle " " with
  | .error (.invalidField .scheduleId _) => pure ()
  | .error error => fail s!"invalid Schedule ID returned {repr error}"
  | .ok _ => fail "invalid Schedule ID produced a handle"
  match ← client.listSchedules cancellation { maximumPages := 1 } with
  | .error (.schedulePageLimitExceeded 1) => pure ()
  | .error error => fail s!"Schedule page bound returned {repr error}"
  | .ok _ => fail "Schedule page bound accepted an unfinished token"
  match ← client.listSchedules cancellation { maximumPages := 0 } with
  | .error (.invalidSchedulePageLimit 0) => pure ()
  | .error error => fail s!"zero Schedule page bound returned {repr error}"
  | .ok _ => fail "zero Schedule page bound issued an RPC"
  let state ← captured.get
  expect (state.lists.size == 1 && (← ids.get) == ["unused"])
    "Schedule validation invoked unrelated effects"

def run : IO Unit := do
  testLifecycleAndPagination
  testValidationAndPageBound
  IO.println "Temporal Schedule client tests passed"

end Temporal.Test.ScheduleClient

def main : IO Unit := Temporal.Test.ScheduleClient.run
