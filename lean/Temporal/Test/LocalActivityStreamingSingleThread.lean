import Temporal.Worker.LocalActivity

namespace Temporal.Test.LocalActivityStreamingSingleThread

open Temporal.Worker

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test synchronization promise was dropped"

private def stringCodec : Payloads.Codec String := {
  encode := fun value => { payloads := #[Payloads.stringPayload value] }
  decode := fun payloads => do
    if payloads.payloads.size != 1 then
      throw (.payloadCount "string" 1 payloads.payloads.size)
    Payloads.stringAt payloads.payloads 0 "string"
}

private def request (seq : UInt32) (input : String) : LocalActivity.Request := {
  seq
  activity_id := s!"single-thread-local-activity-{seq}"
  activity_type := "single-thread.echo"
  arguments := (stringCodec.encode input).payloads
  start_to_close_timeout := some {
    seconds := 60
  }
}

private def run : IO Unit := do
  let firstEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let secondEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let registry ← match LocalActivity.Registry.empty.register
      "single-thread.echo" stringCodec stringCodec
      (fun input _ _ => do
        if input == "first" then
          firstEntered.resolve (some ())
        else if input == "second" then
          secondEntered.resolve (some ())
        else
          fail s!"unexpected handler input: {input}"
        awaitSignal release
        pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"registration failed: {repr error}"
  -- With one scheduler worker, a blocking polling sleep serializes the two
  -- controllers for at least one complete poll interval. The production
  -- sleeper must suspend the controller instead.
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (config := { pollIntervalMilliseconds := 500 })
  let shutdown ← Temporal.Cancellation.create
  let owner ← match ← executor.openStream shutdown with
    | .ok owner => pure owner
    | .error error => fail s!"opening stream failed: {repr error}"
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 1_700_000_000 0
    | fail "test Workflow time was invalid"
  try
    let startedAt ← match ← owner.nowMilliseconds with
      | .ok current => pure current
      | .error error => fail s!"reading initial stream clock failed: {repr error}"
    match ← owner.submit workflowTime #[
        .execute (request 1 "first"),
        .execute (request 2 "second")
      ] with
    | .ok () => pure ()
    | .error error => fail s!"stream submission failed: {repr error}"
    awaitSignal firstEntered
    awaitSignal secondEntered
    let enteredAt ← match ← owner.nowMilliseconds with
      | .ok current => pure current
      | .error error => fail s!"reading entered stream clock failed: {repr error}"
    unless enteredAt >= startedAt && enteredAt - startedAt < 350 do
      fail "Local Activity polling sleep blocked the single scheduler worker"
    release.resolve (some ())
    let mut sequences : Array UInt32 := #[]
    for _ in [0:2] do
      let current ← match ← owner.nowMilliseconds with
        | .ok current => pure current
        | .error error => fail s!"reading stream clock failed: {repr error}"
      match ← owner.waitUntil (current + 1_500) with
      | .ok (.completion completion) =>
          sequences := sequences.push completion.data.seq
      | .ok .deadline =>
          fail "stream completion starved behind its settled signal"
      | .ok .closed => fail "stream closed before publishing its completion"
      | .error error => fail s!"waiting for stream completion failed: {repr error}"
    unless sequences.size == 2 && sequences.contains 1 && sequences.contains 2 do
      fail "stream returned duplicate or missing completions"
    let snapshot ← owner.snapshot
    unless snapshot.valid && snapshot.taskCount == 0 &&
        snapshot.inFlight == 0 && snapshot.bufferedSequences.isEmpty do
      fail "stream did not reap both retained task handles"
    match ← owner.poll with
    | .ok .pending => pure ()
    | .ok _ => fail "stream published a duplicate completion"
    | .error error => fail s!"polling drained stream failed: {repr error}"
  finally
    release.resolve (some ())
    discard <| owner.cancelAndJoin
  IO.println "Single-thread Local Activity streaming test passed"

end Temporal.Test.LocalActivityStreamingSingleThread

def main : IO Unit :=
  Temporal.Test.LocalActivityStreamingSingleThread.run
