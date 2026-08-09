import HaclStar.Hex
import HaclStar.Sha256
import Temporal.Json
import Temporal.Workflow.API

/-!
# Persisted History replay conformance

This test replays a provenance-labelled binary History captured outside this
repository. The fixture remains encoded as canonical
`temporal.api.history.v1.History` protobuf bytes; no Temporal schema or History
event is reproduced in Lean source.
-/

namespace Temporal.Test.SavedHistoryReplay

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def corpusRelativePath (name : String) : String :=
  s!"lean/Temporal/Test/replay_corpus/{name}"

private def findRunfile (name : String) : IO System.FilePath := do
  let relative := corpusRelativePath name
  let runfilesRoot ← IO.getEnv "RUNFILES_DIR"
  let sourceRoot ← IO.getEnv "TEST_SRCDIR"
  let mut candidates := #[
    System.FilePath.mk relative,
    System.FilePath.mk s!"_main/{relative}"
  ]
  for root? in #[runfilesRoot, sourceRoot] do
    if let some root := root? then
      candidates := candidates.push
        (System.FilePath.mk s!"{root}/_main/{relative}")
  for candidate in candidates do
    if ← System.FilePath.pathExists candidate then
      return candidate
  fail s!"saved replay corpus file is missing: {relative}"

private def readRunfile (name : String) : IO String := do
  IO.FS.readFile (← findRunfile name)

private def objectField?
    (value : Temporal.Json.Value) (name : String) :
    Option Temporal.Json.Value :=
  match value with
  | .object fields => fields.get? name
  | _ => none

private def stringField?
    (value : Temporal.Json.Value) (name : String) : Option String :=
  match objectField? value name with
  | some (.string field) => some field
  | _ => none

private def integerField?
    (value : Temporal.Json.Value) (name : String) : Option Int :=
  objectField? value name >>= Temporal.Json.Value.integer?

private def arrayField?
    (value : Temporal.Json.Value) (name : String) :
    Option (Array Temporal.Json.Value) :=
  match objectField? value name with
  | some (.array values) => some values
  | _ => none

private def parseManifest (document : String) : IO Temporal.Json.Value :=
  match Temporal.Json.parseValue document with
  | .ok manifest => pure manifest
  | .error detail => fail s!"saved replay manifest is invalid: {detail}"

private def testManifest : IO String := do
  let manifest ← parseManifest (← readRunfile "manifest.json")
  expect (integerField? manifest "formatVersion" == some 1)
    "saved replay manifest format version changed"
  let some fixtures := arrayField? manifest "fixtures"
    | fail "saved replay manifest has no fixtures array"
  expect (fixtures.size == 1)
    "saved replay manifest must describe exactly one checked-in fixture"
  let some fixture := fixtures[0]?
    | fail "saved replay manifest fixture is missing"
  let some expectedDigest := stringField? fixture "sourceBinarySha256"
    | fail "saved replay fixture SHA-256 is missing"
  expect (stringField? fixture "id" == some "sdk-core-e3f54276-timer" &&
      stringField? fixture "file" ==
        some "sdk-core-e3f54276-timer.history.pb.hex" &&
      stringField? fixture "wireType" ==
        some "temporal.api.history.v1.History" &&
      integerField? fixture "decodedBytes" == some 711 &&
      expectedDigest ==
        "b6640408c3880d5283b38f00de51665b4b16d372f99fdd9747407faade9babfb")
    "saved replay fixture identity or integrity metadata changed"
  let some source := objectField? fixture "source"
    | fail "saved replay fixture source metadata is missing"
  expect (stringField? source "project" == some "temporalio/sdk-core" &&
      stringField? source "commit" ==
        some "e3f54276f971bcc9b6e1d1cf4d0ecbeb853387ae" &&
      stringField? source "sourceBlobGitSha" ==
        some "4b7d5513219c96241dac4826d259d36abe850a6f" &&
      stringField? source "license" == some "MIT")
    "saved replay fixture provenance changed"
  let some workflow := objectField? fixture "workflow"
    | fail "saved replay fixture Workflow metadata is missing"
  expect (stringField? workflow "type" ==
      some "timer_workflow_NqA7v+rB")
    "saved replay fixture Workflow metadata changed"
  let some replayEnvelope := objectField? fixture "replayEnvelope"
    | fail "saved replay fixture replay envelope is missing"
  expect (stringField? replayEnvelope "runId" ==
        some "8212ae33-7a76-4bb1-8496-5e0515d2ce1a")
    "saved replay fixture replay envelope changed"
  pure expectedDigest

private def lowercaseHexNibble? (character : Char) : Option UInt8 :=
  if '0' ≤ character && character ≤ '9' then
    some (character.val - '0'.val).toUInt8
  else if 'a' ≤ character && character ≤ 'f' then
    some (character.val - 'a'.val + 10).toUInt8
  else
    none

private partial def decodeHexChars
    (characters : List Char) (output : Array UInt8 := #[]) :
    Except String ByteArray := do
  match characters with
  | [] => pure (ByteArray.mk output)
  | [_] => throw "saved replay fixture has an odd number of hex digits"
  | highCharacter :: lowCharacter :: rest =>
      let some high := lowercaseHexNibble? highCharacter
        | throw s!"saved replay fixture contains non-lowercase-hex character {repr highCharacter}"
      let some low := lowercaseHexNibble? lowCharacter
        | throw s!"saved replay fixture contains non-lowercase-hex character {repr lowCharacter}"
      decodeHexChars rest (output.push (high * 16 + low))

private def decodeHex (document : String) : IO ByteArray := do
  let characters := document.toList.filter fun character =>
    character != ' ' && character != '\t' &&
      character != '\r' && character != '\n'
  match decodeHexChars characters with
  | .ok bytes => pure bytes
  | .error detail => fail detail

private def unitCodec : Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun payloads =>
    if payloads.payloads.isEmpty then
      pure ()
    else
      throw (.payloadCount "workflow value" 0 payloads.payloads.size)
}

private def timerRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Timer.sleep {
      timer_id := "0"
      start_to_fire_timeout := some { seconds := 1 }
    }
    pure ()
}

private def changedRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Activity.start .tryCancel {
      activity_id := "changed"
      activity_type := some { name := "ChangedActivity" }
    }
    Workflow.quiesce
}

private def execution : Activation.WorkflowExecution := {
  workflow_id := "timer_workflow_NqA7v+rB"
  run_id := "8212ae33-7a76-4bb1-8496-5e0515d2ce1a"
}

private def workflowType : Engine.WireWorkflowType := {
  name := "timer_workflow_NqA7v+rB"
}

private def loadHistoryBytes (expectedDigest : String) : IO ByteArray := do
  let bytes ← decodeHex
    (← readRunfile "sdk-core-e3f54276-timer.history.pb.hex")
  expect (bytes.size == 711)
    "saved replay fixture decoded byte length changed"
  expect (HaclStar.Hex.encode (HaclStar.sha256 bytes) == expectedDigest)
    "saved replay fixture SHA-256 does not match its provenance manifest"
  pure bytes

private def testPersistedTimerReplay (encoded : ByteArray) : IO Unit := do
  let result ← match timerRegistration.replayClosedProto "default"
      execution workflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
    | .ok result => pure result
    | .error error =>
        fail s!"persisted SDK Core Timer History failed replay: {repr error}"
  expect (result.activationCount == 2 && result.terminalEventId == 10)
    "persisted Timer History activation or terminal boundary changed"
  expect (result.finalState.terminalSelected &&
      result.finalState.pendingUpdates.isEmpty)
    "persisted Timer History did not leave the deterministic frontend settled"
  expect (result.finalStore.timers.size == 1 &&
      result.finalStore.pendingJobs.isEmpty &&
      Machine.Store.commandPlanSize result.finalStore == 0)
    "persisted Timer History did not leave the Timer machine store settled"
  match result.finalStore.terminal with
  | .closed close =>
      expect (close.family == .completed && close.eventId == 10)
        "persisted Timer History terminal machine result changed"
  | _ => fail "persisted Timer History did not close the terminal machine"
  expect (result.matchedCommands.map (fun matched => matched.eventId) ==
      #[5, 10] &&
      result.matchedCommands.map (fun matched => matched.kind) ==
        #[.startTimer, .completeWorkflow])
    "persisted Timer History command matches changed"

private def testChangedWorkflowNondeterminism (encoded : ByteArray) : IO Unit := do
  match changedRegistration.replayClosedProto "default"
      execution workflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
  | .error (.replay (.commandReplay (.commandKindMismatch
      5 0 .scheduleActivity .startTimer))) => pure ()
  | .error error =>
      fail s!"changed Workflow nondeterminism error changed: {repr error}"
  | .ok _ =>
      fail "a changed Activity Workflow replayed against persisted Timer History"

def runTests : IO Unit := do
  let expectedDigest ← testManifest
  let encoded ← loadHistoryBytes expectedDigest
  testPersistedTimerReplay encoded
  testChangedWorkflowNondeterminism encoded
  IO.println "Temporal persisted History replay conformance tests passed"

end Temporal.Test.SavedHistoryReplay

def main : IO Unit :=
  Temporal.Test.SavedHistoryReplay.runTests
