import HaclStar.Hex
import HaclStar.Sha256
import Temporal.Json
import Temporal.Workflow.API

/-!
# Persisted History replay conformance

This test replays provenance-labelled binary Histories from an upstream corpus,
this SDK, and another official SDK. Every fixture remains encoded as canonical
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

private def stringArrayField?
    (value : Temporal.Json.Value) (name : String) :
    Option (Array String) := do
  let values ← arrayField? value name
  let mut strings := #[]
  for value in values do
    match value with
    | .string string => strings := strings.push string
    | _ => failure
  pure strings

private def integerArrayField?
    (value : Temporal.Json.Value) (name : String) :
    Option (Array Int) := do
  let values ← arrayField? value name
  let mut integers := #[]
  for value in values do
    let integer ← value.integer?
    integers := integers.push integer
  pure integers

private def parseManifest (document : String) : IO Temporal.Json.Value :=
  match Temporal.Json.parseValue document with
  | .ok manifest => pure manifest
  | .error detail => fail s!"saved replay manifest is invalid: {detail}"

private structure FixtureDigests where
  upstream : String
  sameBuild : String
  goSdk : String
  goActivity : String
  goChild : String
  goSignal : String
  goCancel : String
  goContinue : String

private def fixtureById?
    (fixtures : Array Temporal.Json.Value) (id : String) :
    Option Temporal.Json.Value :=
  fixtures.find? fun fixture => stringField? fixture "id" == some id

private def testManifest : IO FixtureDigests := do
  let manifest ← parseManifest (← readRunfile "manifest.json")
  expect (integerField? manifest "formatVersion" == some 1)
    "saved replay manifest format version changed"
  let some fixtures := arrayField? manifest "fixtures"
    | fail "saved replay manifest has no fixtures array"
  expect (fixtures.size == 8)
    "saved replay manifest must describe exactly eight checked-in fixtures"
  let some upstream := fixtureById? fixtures "sdk-core-e3f54276-timer"
    | fail "saved upstream replay fixture is missing"
  let some sameBuild :=
      fixtureById? fixtures "temporal-sdk-lean-df3508b-timer"
    | fail "saved same-build replay fixture is missing"
  let some goSdk := fixtureById? fixtures "temporal-sdk-go-a8750ab-timer"
    | fail "saved Go SDK replay fixture is missing"
  let some goActivity :=
      fixtureById? fixtures "temporal-sdk-go-a8750ab-activity"
    | fail "saved Go SDK Activity replay fixture is missing"
  let some goChild := fixtureById? fixtures "temporal-sdk-go-a8750ab-child"
    | fail "saved Go SDK Child replay fixture is missing"
  let some goSignal := fixtureById? fixtures "temporal-sdk-go-a8750ab-signal"
    | fail "saved Go SDK Signal replay fixture is missing"
  let some goCancel := fixtureById? fixtures "temporal-sdk-go-a8750ab-cancel"
    | fail "saved Go SDK cancellation replay fixture is missing"
  let some goContinue := fixtureById? fixtures "temporal-sdk-go-a8750ab-continue"
    | fail "saved Go SDK Continue-As-New replay fixture is missing"
  let some upstreamDigest := stringField? upstream "sourceBinarySha256"
    | fail "saved upstream replay fixture SHA-256 is missing"
  let some sameBuildDigest := stringField? sameBuild "sourceBinarySha256"
    | fail "saved same-build replay fixture SHA-256 is missing"
  let some goSdkDigest := stringField? goSdk "sourceBinarySha256"
    | fail "saved Go SDK replay fixture SHA-256 is missing"
  let some goActivityDigest := stringField? goActivity "sourceBinarySha256"
    | fail "saved Go SDK Activity replay fixture SHA-256 is missing"
  let some goChildDigest := stringField? goChild "sourceBinarySha256"
    | fail "saved Go SDK Child replay fixture SHA-256 is missing"
  let some goSignalDigest := stringField? goSignal "sourceBinarySha256"
    | fail "saved Go SDK Signal replay fixture SHA-256 is missing"
  let some goCancelDigest := stringField? goCancel "sourceBinarySha256"
    | fail "saved Go SDK cancellation replay fixture SHA-256 is missing"
  let some goContinueDigest := stringField? goContinue "sourceBinarySha256"
    | fail "saved Go SDK Continue-As-New replay fixture SHA-256 is missing"
  expect (stringField? upstream "file" ==
        some "sdk-core-e3f54276-timer.history.pb.hex" &&
      stringField? upstream "wireType" ==
        some "temporal.api.history.v1.History" &&
      stringField? upstream "encoding" ==
        some "lowercase-hex-of-protobuf-binary" &&
      integerField? upstream "decodedBytes" == some 711 &&
      upstreamDigest ==
        "b6640408c3880d5283b38f00de51665b4b16d372f99fdd9747407faade9babfb")
    "saved upstream replay fixture identity or integrity metadata changed"
  let some upstreamSource := objectField? upstream "source"
    | fail "saved upstream replay fixture source metadata is missing"
  expect (stringField? upstreamSource "project" == some "temporalio/sdk-core" &&
      stringField? upstreamSource "commit" ==
        some "e3f54276f971bcc9b6e1d1cf4d0ecbeb853387ae" &&
      stringField? upstreamSource "sourceBlobGitSha" ==
        some "4b7d5513219c96241dac4826d259d36abe850a6f" &&
      stringField? upstreamSource "license" == some "MIT")
    "saved upstream replay fixture provenance changed"
  let some upstreamWorkflow := objectField? upstream "workflow"
    | fail "saved upstream replay fixture Workflow metadata is missing"
  expect (stringField? upstreamWorkflow "type" ==
      some "timer_workflow_NqA7v+rB")
    "saved upstream replay fixture Workflow metadata changed"
  let some upstreamEnvelope := objectField? upstream "replayEnvelope"
    | fail "saved upstream replay fixture replay envelope is missing"
  expect (stringField? upstreamEnvelope "namespace" == some "default" &&
      stringField? upstreamEnvelope "workflowId" ==
        some "timer_workflow_NqA7v+rB" &&
      stringField? upstreamEnvelope "runId" ==
        some "8212ae33-7a76-4bb1-8496-5e0515d2ce1a")
    "saved upstream replay fixture replay envelope changed"
  expect (stringField? sameBuild "file" ==
        some "temporal-sdk-lean-df3508b-timer.history.pb.hex" &&
      stringField? sameBuild "wireType" ==
        some "temporal.api.history.v1.History" &&
      stringField? sameBuild "encoding" ==
        some "lowercase-hex-of-protobuf-binary" &&
      integerField? sameBuild "decodedBytes" == some 1102 &&
      sameBuildDigest ==
        "0ff8dca4259db8b8e9b96eca29f91b323f3dd0a7f46f36e9e77b00ad60b576f4")
    "saved same-build replay fixture identity or integrity metadata changed"
  let some sameBuildSource := objectField? sameBuild "source"
    | fail "saved same-build replay fixture source metadata is missing"
  expect (stringField? sameBuildSource "project" ==
        some "temporal-sdk-lean" &&
      stringField? sameBuildSource "commit" ==
        some "df3508bfc9242f6ccb1466da0c12c11e0bd6198b" &&
      stringField? sameBuildSource "producerTarget" ==
        some "//live_timer_capture_20260810t104403z:capture" &&
      stringField? sameBuildSource "sdkName" ==
        some "temporal-sdk-lean" &&
      stringField? sameBuildSource "sdkVersion" == some "0.1.0")
    "saved same-build replay fixture producer provenance changed"
  let some capture := objectField? sameBuild "capture"
    | fail "saved same-build replay fixture capture metadata is missing"
  expect (stringField? capture "kind" ==
        some "live-same-build-execute-save-replay" &&
      stringField? capture "serverVersion" == some "1.31.1" &&
      stringField? capture "clusterId" ==
        some "e3e722b3-2b2a-4662-a4a8-df06008a178c" &&
      stringField? capture "persistence" == some "PostgreSQL" &&
      stringField? capture "visibility" == some "PostgreSQL" &&
      integerField? capture "historyPageCount" == some 1)
    "saved same-build replay fixture server provenance changed"
  let some sameBuildWorkflow := objectField? sameBuild "workflow"
    | fail "saved same-build replay fixture Workflow metadata is missing"
  expect (stringField? sameBuildWorkflow "type" ==
        some "LeanSameBuildTimer20260810T104403Z" &&
      stringField? sameBuildWorkflow "taskQueue" ==
        some "lean-same-build-timer-20260810t104403z" &&
      stringField? sameBuildWorkflow "timerId" ==
        some "same-build-timer" &&
      stringField? sameBuildWorkflow "workerIdentity" ==
        some "temporal-lean-worker-1d50f5f0-df34-44dd-9165-8e4131d00c57")
    "saved same-build replay fixture Workflow provenance changed"
  let some sameBuildEnvelope := objectField? sameBuild "replayEnvelope"
    | fail "saved same-build replay fixture replay envelope is missing"
  expect (stringField? sameBuildEnvelope "namespace" == some "default" &&
      stringField? sameBuildEnvelope "workflowId" ==
        some "lean-same-build-timer-20260810t104403z" &&
      stringField? sameBuildEnvelope "runId" ==
        some "019feb48-acef-7683-a16f-87cb67cfe9fd")
    "saved same-build replay fixture replay envelope changed"
  let some sameBuildExpected := objectField? sameBuild "expected"
    | fail "saved same-build replay fixture expectations are missing"
  expect (integerField? sameBuildExpected "activationCount" == some 2 &&
      integerField? sameBuildExpected "terminalEventId" == some 10 &&
      integerArrayField? sameBuildExpected "matchedCommandEventIds" ==
        some #[5, 10] &&
      stringArrayField? sameBuildExpected "matchedCommandKinds" ==
        some #["startTimer", "completeWorkflow"])
    "saved same-build replay fixture expectations changed"
  expect (stringField? goSdk "file" ==
        some "temporal-sdk-go-a8750ab-timer.history.pb.hex" &&
      stringField? goSdk "wireType" ==
        some "temporal.api.history.v1.History" &&
      integerField? goSdk "decodedBytes" == some 1080 &&
      goSdkDigest ==
        "e6941163a0a0e1dac232d3f0645c537a2b979cd2acaf11bfa1d6535ff5bf6e61")
    "saved Go SDK replay fixture identity or integrity metadata changed"
  let some goSource := objectField? goSdk "source"
    | fail "saved Go SDK replay fixture source metadata is missing"
  expect (stringField? goSource "project" == some "temporalio/sdk-go" &&
      stringField? goSource "commit" ==
        some "a8750ab4caa9470a1f74f05956deebc7eda5e916" &&
      stringField? goSource "sdkVersionRecordedInHistory" == some "1.47.0")
    "saved Go SDK replay fixture producer provenance changed"
  let some goCapture := objectField? goSdk "capture"
    | fail "saved Go SDK replay fixture capture metadata is missing"
  expect (stringField? goCapture "kind" ==
        some "live-cross-sdk-execute-save-replay" &&
      stringField? goCapture "serverVersion" == some "1.31.1" &&
      stringField? goCapture "clusterId" ==
        some "e3e722b3-2b2a-4662-a4a8-df06008a178c" &&
      stringField? goCapture "persistence" == some "PostgreSQL" &&
      stringField? goCapture "visibility" == some "PostgreSQL" &&
      integerField? goCapture "historyPageCount" == some 1)
    "saved Go SDK replay fixture server provenance changed"
  let some goEnvelope := objectField? goSdk "replayEnvelope"
    | fail "saved Go SDK replay fixture replay envelope is missing"
  expect (stringField? goEnvelope "namespace" == some "default" &&
      stringField? goEnvelope "workflowId" ==
        some "temporal-sdk-lean-conformance-go-a8750ab-20260811" &&
      stringField? goEnvelope "runId" ==
        some "019ff0b3-7f9e-73f1-9b38-76c6ceeda6dc")
    "saved Go SDK replay fixture replay envelope changed"
  let some goExpected := objectField? goSdk "expected"
    | fail "saved Go SDK replay fixture expectations are missing"
  expect (integerField? goExpected "activationCount" == some 2 &&
      integerField? goExpected "terminalEventId" == some 10 &&
      integerArrayField? goExpected "matchedCommandEventIds" == some #[5, 10] &&
      stringArrayField? goExpected "matchedCommandKinds" ==
        some #["startTimer", "completeWorkflow"])
    "saved Go SDK replay fixture expectations changed"
  expect (stringField? goActivity "file" ==
        some "temporal-sdk-go-a8750ab-activity.history.pb.hex" &&
      stringField? goActivity "wireType" ==
        some "temporal.api.history.v1.History" &&
      integerField? goActivity "decodedBytes" == some 1329 &&
      goActivityDigest ==
        "1feaabf43566454991749b7c30328b64c9747182cd3f492bd334f02563604e8b")
    "saved Go SDK Activity fixture identity or integrity metadata changed"
  let some goActivitySource := objectField? goActivity "source"
    | fail "saved Go SDK Activity producer provenance is missing"
  expect (stringField? goActivitySource "project" == some "temporalio/sdk-go" &&
      stringField? goActivitySource "commit" ==
        some "a8750ab4caa9470a1f74f05956deebc7eda5e916" &&
      stringField? goActivitySource "sdkVersionRecordedInHistory" == some "1.47.0")
    "saved Go SDK Activity producer provenance changed"
  let some goActivityCapture := objectField? goActivity "capture"
    | fail "saved Go SDK Activity server provenance is missing"
  expect (stringField? goActivityCapture "serverVersion" == some "1.31.1" &&
      stringField? goActivityCapture "kind" ==
        some "live-cross-sdk-execute-save-replay" &&
      stringField? goActivityCapture "clusterId" ==
        some "e3e722b3-2b2a-4662-a4a8-df06008a178c" &&
      stringField? goActivityCapture "persistence" == some "PostgreSQL" &&
      stringField? goActivityCapture "visibility" == some "PostgreSQL" &&
      integerField? goActivityCapture "historyPageCount" == some 1)
    "saved Go SDK Activity server provenance changed"
  let some goActivityEnvelope := objectField? goActivity "replayEnvelope"
    | fail "saved Go SDK Activity replay envelope is missing"
  expect (stringField? goActivityEnvelope "namespace" == some "default" &&
      stringField? goActivityEnvelope "workflowId" ==
        some "temporal-sdk-lean-conformance-go-activity-a8750ab-20260811" &&
      stringField? goActivityEnvelope "runId" ==
        some "019ff0c0-f272-7b86-ae7f-dd1ba739f99d")
    "saved Go SDK Activity replay envelope changed"
  let some goActivityExpected := objectField? goActivity "expected"
    | fail "saved Go SDK Activity expectations are missing"
  expect (integerField? goActivityExpected "activationCount" == some 2 &&
      integerField? goActivityExpected "terminalEventId" == some 11 &&
      integerArrayField? goActivityExpected "matchedCommandEventIds" == some #[5, 11] &&
      stringArrayField? goActivityExpected "matchedCommandKinds" ==
        some #["scheduleActivity", "completeWorkflow"])
    "saved Go SDK Activity replay expectations changed"
  expect (stringField? goChild "file" ==
        some "temporal-sdk-go-a8750ab-child.history.pb.hex" &&
      stringField? goChild "wireType" ==
        some "temporal.api.history.v1.History" &&
      integerField? goChild "decodedBytes" == some 2014 &&
      goChildDigest ==
        "ae72fac37ac52164582becbc7a1ecee30fcd4081c1aff4bb7b72f971cac34023")
    "saved Go SDK Child fixture identity or integrity metadata changed"
  let some goChildSource := objectField? goChild "source"
    | fail "saved Go SDK Child producer provenance is missing"
  expect (stringField? goChildSource "project" == some "temporalio/sdk-go" &&
      stringField? goChildSource "commit" ==
        some "a8750ab4caa9470a1f74f05956deebc7eda5e916" &&
      stringField? goChildSource "sdkVersionRecordedInHistory" == some "1.47.0")
    "saved Go SDK Child producer provenance changed"
  let some goChildCapture := objectField? goChild "capture"
    | fail "saved Go SDK Child server provenance is missing"
  expect (stringField? goChildCapture "kind" ==
        some "live-cross-sdk-execute-save-replay" &&
      stringField? goChildCapture "serverVersion" == some "1.31.1" &&
      stringField? goChildCapture "clusterId" ==
        some "e3e722b3-2b2a-4662-a4a8-df06008a178c" &&
      stringField? goChildCapture "persistence" == some "PostgreSQL" &&
      stringField? goChildCapture "visibility" == some "PostgreSQL" &&
      integerField? goChildCapture "historyPageCount" == some 1)
    "saved Go SDK Child server provenance changed"
  let some goChildEnvelope := objectField? goChild "replayEnvelope"
    | fail "saved Go SDK Child replay envelope is missing"
  expect (stringField? goChildEnvelope "namespace" == some "default" &&
      stringField? goChildEnvelope "workflowId" ==
        some "temporal-sdk-lean-conformance-go-child-a8750ab-20260811" &&
      stringField? goChildEnvelope "runId" ==
        some "019ff0c4-1202-7195-8c1c-59e635173fa4")
    "saved Go SDK Child replay envelope changed"
  let some goChildExpected := objectField? goChild "expected"
    | fail "saved Go SDK Child expectations are missing"
  expect (integerField? goChildExpected "activationCount" == some 3 &&
      integerField? goChildExpected "terminalEventId" == some 14 &&
      integerArrayField? goChildExpected "matchedCommandEventIds" == some #[5, 14] &&
      stringArrayField? goChildExpected "matchedCommandKinds" ==
        some #["startChildWorkflow", "completeWorkflow"])
    "saved Go SDK Child replay expectations changed"
  expect (stringField? goSignal "file" ==
        some "temporal-sdk-go-a8750ab-signal.history.pb.hex" &&
      stringField? goSignal "wireType" ==
        some "temporal.api.history.v1.History" &&
      integerField? goSignal "decodedBytes" == some 1339 &&
      goSignalDigest ==
        "74468864a37b92514c273a46331c474e16df20d202dc1e524caa2b3385811807")
    "saved Go SDK Signal fixture identity or integrity metadata changed"
  let some goSignalSource := objectField? goSignal "source"
    | fail "saved Go SDK Signal producer provenance is missing"
  expect (stringField? goSignalSource "project" == some "temporalio/sdk-go" &&
      stringField? goSignalSource "commit" ==
        some "a8750ab4caa9470a1f74f05956deebc7eda5e916" &&
      stringField? goSignalSource "sdkVersionRecordedInHistory" == some "1.47.0")
    "saved Go SDK Signal producer provenance changed"
  let some goSignalCapture := objectField? goSignal "capture"
    | fail "saved Go SDK Signal server provenance is missing"
  expect (stringField? goSignalCapture "kind" ==
        some "live-cross-sdk-execute-save-replay" &&
      stringField? goSignalCapture "serverVersion" == some "1.31.1" &&
      stringField? goSignalCapture "clusterId" ==
        some "e3e722b3-2b2a-4662-a4a8-df06008a178c" &&
      stringField? goSignalCapture "persistence" == some "PostgreSQL" &&
      stringField? goSignalCapture "visibility" == some "PostgreSQL" &&
      integerField? goSignalCapture "historyPageCount" == some 1)
    "saved Go SDK Signal server provenance changed"
  let some goSignalEnvelope := objectField? goSignal "replayEnvelope"
    | fail "saved Go SDK Signal replay envelope is missing"
  expect (stringField? goSignalEnvelope "namespace" == some "default" &&
      stringField? goSignalEnvelope "workflowId" ==
        some "temporal-sdk-lean-conformance-go-signal-a8750ab-20260811" &&
      stringField? goSignalEnvelope "runId" ==
        some "019ff0cd-7317-7572-8fcb-22c67d77de65")
    "saved Go SDK Signal replay envelope changed"
  let some goSignalExpected := objectField? goSignal "expected"
    | fail "saved Go SDK Signal expectations are missing"
  expect (integerField? goSignalExpected "activationCount" == some 2 &&
      integerField? goSignalExpected "terminalEventId" == some 10 &&
      integerArrayField? goSignalExpected "matchedCommandEventIds" ==
        some #[5, 10] &&
      stringArrayField? goSignalExpected "matchedCommandKinds" ==
        some #["signalExternalWorkflow", "completeWorkflow"])
    "saved Go SDK Signal replay expectations changed"
  expect (stringField? goCancel "file" ==
        some "temporal-sdk-go-a8750ab-cancel.history.pb.hex" &&
      stringField? goCancel "wireType" ==
        some "temporal.api.history.v1.History" &&
      integerField? goCancel "decodedBytes" == some 1425 &&
      goCancelDigest ==
        "a9b316c4eede8c8d6d4c7637d18f951f1d47c68f646cdc46201718d7beeaba06")
    "saved Go SDK cancellation fixture identity or integrity metadata changed"
  let some goCancelSource := objectField? goCancel "source"
    | fail "saved Go SDK cancellation producer provenance is missing"
  expect (stringField? goCancelSource "project" == some "temporalio/sdk-go" &&
      stringField? goCancelSource "commit" ==
        some "a8750ab4caa9470a1f74f05956deebc7eda5e916" &&
      stringField? goCancelSource "sdkVersionRecordedInHistory" == some "1.47.0")
    "saved Go SDK cancellation producer provenance changed"
  let some goCancelCapture := objectField? goCancel "capture"
    | fail "saved Go SDK cancellation server provenance is missing"
  expect (stringField? goCancelCapture "kind" ==
        some "live-cross-sdk-execute-save-replay" &&
      stringField? goCancelCapture "serverVersion" == some "1.31.1" &&
      stringField? goCancelCapture "clusterId" ==
        some "e3e722b3-2b2a-4662-a4a8-df06008a178c" &&
      stringField? goCancelCapture "persistence" == some "PostgreSQL" &&
      stringField? goCancelCapture "visibility" == some "PostgreSQL" &&
      integerField? goCancelCapture "historyPageCount" == some 1)
    "saved Go SDK cancellation server provenance changed"
  let some goCancelEnvelope := objectField? goCancel "replayEnvelope"
    | fail "saved Go SDK cancellation replay envelope is missing"
  expect (stringField? goCancelEnvelope "namespace" == some "default" &&
      stringField? goCancelEnvelope "workflowId" ==
        some "temporal-sdk-lean-conformance-go-cancel-a8750ab-20260811" &&
      stringField? goCancelEnvelope "runId" ==
        some "019ff0d2-1259-793d-9cfc-538c565d3e90")
    "saved Go SDK cancellation replay envelope changed"
  let some goCancelExpected := objectField? goCancel "expected"
    | fail "saved Go SDK cancellation expectations are missing"
  expect (integerField? goCancelExpected "activationCount" == some 2 &&
      integerField? goCancelExpected "terminalEventId" == some 10 &&
      integerArrayField? goCancelExpected "matchedCommandEventIds" ==
        some #[5, 10] &&
      stringArrayField? goCancelExpected "matchedCommandKinds" ==
        some #["requestCancelExternalWorkflow", "completeWorkflow"])
    "saved Go SDK cancellation replay expectations changed"
  expect (stringField? goContinue "file" ==
        some "temporal-sdk-go-a8750ab-continue.history.pb.hex" &&
      stringField? goContinue "wireType" ==
        some "temporal.api.history.v1.History" &&
      integerField? goContinue "decodedBytes" == some 823 &&
      goContinueDigest ==
        "0c266cb997b5e487e044f50a5c5d1875f52955eda0f48ad521464e9842dfa3da")
    "saved Go SDK Continue-As-New fixture identity or integrity metadata changed"
  let some goContinueSource := objectField? goContinue "source"
    | fail "saved Go SDK Continue-As-New producer provenance is missing"
  expect (stringField? goContinueSource "project" == some "temporalio/sdk-go" &&
      stringField? goContinueSource "commit" ==
        some "a8750ab4caa9470a1f74f05956deebc7eda5e916" &&
      stringField? goContinueSource "sdkVersionRecordedInHistory" == some "1.47.0")
    "saved Go SDK Continue-As-New producer provenance changed"
  let some goContinueCapture := objectField? goContinue "capture"
    | fail "saved Go SDK Continue-As-New server provenance is missing"
  expect (stringField? goContinueCapture "kind" ==
        some "live-cross-sdk-execute-save-replay" &&
      stringField? goContinueCapture "serverVersion" == some "1.31.1" &&
      stringField? goContinueCapture "clusterId" ==
        some "e3e722b3-2b2a-4662-a4a8-df06008a178c" &&
      stringField? goContinueCapture "persistence" == some "PostgreSQL" &&
      stringField? goContinueCapture "visibility" == some "PostgreSQL" &&
      integerField? goContinueCapture "historyPageCount" == some 1)
    "saved Go SDK Continue-As-New server provenance changed"
  let some goContinueEnvelope := objectField? goContinue "replayEnvelope"
    | fail "saved Go SDK Continue-As-New replay envelope is missing"
  expect (stringField? goContinueEnvelope "namespace" == some "default" &&
      stringField? goContinueEnvelope "workflowId" ==
        some "temporal-sdk-lean-conformance-go-continue-a8750ab-20260811" &&
      stringField? goContinueEnvelope "runId" ==
        some "019ff0d6-b773-7284-90fc-163e16f42d52")
    "saved Go SDK Continue-As-New replay envelope changed"
  let some goContinueExpected := objectField? goContinue "expected"
    | fail "saved Go SDK Continue-As-New expectations are missing"
  expect (integerField? goContinueExpected "activationCount" == some 1 &&
      integerField? goContinueExpected "terminalEventId" == some 5 &&
      integerArrayField? goContinueExpected "matchedCommandEventIds" == some #[5] &&
      stringArrayField? goContinueExpected "matchedCommandKinds" ==
        some #["continueAsNew"])
    "saved Go SDK Continue-As-New replay expectations changed"
  pure {
    upstream := upstreamDigest
    sameBuild := sameBuildDigest
    goSdk := goSdkDigest
    goActivity := goActivityDigest
    goChild := goChildDigest
    goSignal := goSignalDigest
    goCancel := goCancelDigest
    goContinue := goContinueDigest
  }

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

private def timerRegistration
    (timerId : String) (summary : String := "") : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Timer.sleepWithOptions {
      timer_id := timerId
      start_to_fire_timeout := some { seconds := 1 }
    } { summary }
    pure ()
}

private def changedRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Activity.start .TRY_CANCEL {
      activity_id := "changed"
      activity_type := some { name := "ChangedActivity" }
    }
    Workflow.quiesce
}

private def goActivityRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let handle ← Activity.start .TRY_CANCEL {
      activity_id := "go-activity"
      activity_type := some { name := "LeanConformanceGoActivityHandlerA8750ab" }
      task_queue := some {
        name := "temporal-sdk-lean-conformance"
        kind := Temporal.Proto.taskQueueKindNormal
      }
      input := some { payloads := #[] }
      start_to_close_timeout := some { seconds := 10 }
    }
    let _ ← Activity.await handle
    pure ()
}

private def goChildRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let handle ← Child.startPreservingControl {
      «namespace» := "default"
      workflow_id :=
        "temporal-sdk-lean-conformance-go-child-run-a8750ab-20260811"
      workflow_type := some { name := "LeanConformanceGoChildHandlerA8750ab" }
      task_queue := some {
        name := "temporal-sdk-lean-conformance"
        kind := Temporal.Proto.taskQueueKindNormal
      }
    }
    match ← Child.awaitOutcome handle with
    | .ok _ => pure ()
    | .error _ => Workflow.failMessage "Go Child failed to start"
}

private def goSignalRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let handle ← External.signal {
      «namespace» := "default"
      execution := some {
        workflow_id :=
          "temporal-sdk-lean-conformance-go-signal-target-a8750ab-20260811"
      }
      signal_name := "lean-conformance-signal"
      control := "5"
    }
    match ← External.awaitSignal handle with
    | .succeeded => pure ()
    | _ => Workflow.failMessage "Go external Signal failed"
}

private def goCancelRegistration : Registered Unit Unit := {
  inputCodec := { unitCodec with decode := fun _ => pure () }
  resultCodec := unitCodec
  workflow := fun _ => do
    let handle ← External.requestCancellation {
      «namespace» := "default"
      workflow_id :=
        "temporal-sdk-lean-conformance-go-cancel-target-a8750ab-20260811"
      run_id := "019ff0d2-1254-7322-846c-c7ebd1f2902e"
      control := "5"
    }
    match ← External.awaitCancellation handle with
    | .succeeded => pure ()
    | _ => Workflow.failMessage "Go external cancellation failed"
}

private def goContinueRegistration : Registered Unit Unit := {
  inputCodec := { unitCodec with decode := fun _ => pure () }
  resultCodec := unitCodec
  workflow := fun _ =>
    Workflow.continueAsNew {
      workflow_type := some { name := "LeanConformanceGoContinueA8750ab" }
      task_queue := some {
        name := "temporal-sdk-lean-conformance"
        kind := Temporal.Proto.taskQueueKindNormal
      }
      input := some { payloads := #[{
        metadata := ({} : Std.HashMap String ByteArray).insert
          "encoding" "json/plain".toUTF8
        data := "true".toUTF8
      }] }
      workflow_task_timeout := some { seconds := 10 }
    }
}

private def upstreamExecution : Activation.WorkflowExecution := {
  workflow_id := "timer_workflow_NqA7v+rB"
  run_id := "8212ae33-7a76-4bb1-8496-5e0515d2ce1a"
}

private def upstreamWorkflowType : Engine.WireWorkflowType := {
  name := "timer_workflow_NqA7v+rB"
}

private def sameBuildExecution : Activation.WorkflowExecution := {
  workflow_id := "lean-same-build-timer-20260810t104403z"
  run_id := "019feb48-acef-7683-a16f-87cb67cfe9fd"
}

private def sameBuildWorkflowType : Engine.WireWorkflowType := {
  name := "LeanSameBuildTimer20260810T104403Z"
}

private def sameBuildWorkerIdentity : String :=
  "temporal-lean-worker-1d50f5f0-df34-44dd-9165-8e4131d00c57"

private def goSdkExecution : Activation.WorkflowExecution := {
  workflow_id := "temporal-sdk-lean-conformance-go-a8750ab-20260811"
  run_id := "019ff0b3-7f9e-73f1-9b38-76c6ceeda6dc"
}

private def goSdkWorkflowType : Engine.WireWorkflowType := {
  name := "LeanConformanceGoTimerA8750ab"
}

private def goActivityExecution : Activation.WorkflowExecution := {
  workflow_id := "temporal-sdk-lean-conformance-go-activity-a8750ab-20260811"
  run_id := "019ff0c0-f272-7b86-ae7f-dd1ba739f99d"
}

private def goActivityWorkflowType : Engine.WireWorkflowType := {
  name := "LeanConformanceGoActivityA8750ab"
}

private def goChildExecution : Activation.WorkflowExecution := {
  workflow_id := "temporal-sdk-lean-conformance-go-child-a8750ab-20260811"
  run_id := "019ff0c4-1202-7195-8c1c-59e635173fa4"
}

private def goChildWorkflowType : Engine.WireWorkflowType := {
  name := "LeanConformanceGoChildParentA8750ab"
}

private def goSignalExecution : Activation.WorkflowExecution := {
  workflow_id := "temporal-sdk-lean-conformance-go-signal-a8750ab-20260811"
  run_id := "019ff0cd-7317-7572-8fcb-22c67d77de65"
}

private def goSignalWorkflowType : Engine.WireWorkflowType := {
  name := "LeanConformanceGoSignalSenderA8750ab"
}

private def goCancelExecution : Activation.WorkflowExecution := {
  workflow_id := "temporal-sdk-lean-conformance-go-cancel-a8750ab-20260811"
  run_id := "019ff0d2-1259-793d-9cfc-538c565d3e90"
}

private def goCancelWorkflowType : Engine.WireWorkflowType := {
  name := "LeanConformanceGoCancelSenderA8750ab"
}

private def goContinueExecution : Activation.WorkflowExecution := {
  workflow_id := "temporal-sdk-lean-conformance-go-continue-a8750ab-20260811"
  run_id := "019ff0d6-b773-7284-90fc-163e16f42d52"
}

private def goContinueWorkflowType : Engine.WireWorkflowType := {
  name := "LeanConformanceGoContinueA8750ab"
}

private def loadHistoryBytes
    (file : String) (decodedBytes : Nat) (expectedDigest : String) :
    IO ByteArray := do
  let bytes ← decodeHex (← readRunfile file)
  expect (bytes.size == decodedBytes)
    s!"saved replay fixture {file} decoded byte length changed"
  expect (HaclStar.Hex.encode (HaclStar.sha256 bytes) == expectedDigest)
    s!"saved replay fixture {file} SHA-256 does not match its provenance manifest"
  pure bytes

private def testSameBuildHistoryProvenance (encoded : ByteArray) : IO Unit := do
  let history ← match
      _root_.temporal.api.history.v1.History.decode encoded with
    | .ok history => pure history
    | .error error =>
        fail s!"same-build provenance History did not decode: {repr error}"
  expect (history.events.size == 10)
    "same-build provenance History event count changed"
  let expectedTypes := #[
    Temporal.Proto.eventWorkflowExecutionStarted,
    Temporal.Proto.eventWorkflowTaskScheduled,
    Temporal.Proto.eventWorkflowTaskStarted,
    Temporal.Proto.eventWorkflowTaskCompleted,
    Temporal.Proto.eventTimerStarted,
    Temporal.Proto.eventTimerFired,
    Temporal.Proto.eventWorkflowTaskScheduled,
    Temporal.Proto.eventWorkflowTaskStarted,
    Temporal.Proto.eventWorkflowTaskCompleted,
    Temporal.Proto.eventWorkflowExecutionCompleted
  ]
  for index in [0:history.events.size] do
    let event := history.events[index]!
    expect (event.event_id == Int64.ofNat (index + 1) &&
        event.event_type == expectedTypes[index]!)
      s!"same-build provenance History event {index + 1} changed"
  let some first := history.events[0]?
    | fail "same-build provenance History omitted its start event"
  let some (.workflow_execution_started_event_attributes started) :=
      first.attributes
    | fail "same-build provenance History start attributes changed"
  expect (started.workflow_id == sameBuildExecution.workflow_id &&
      started.original_execution_run_id == sameBuildExecution.run_id &&
      started.first_execution_run_id == sameBuildExecution.run_id &&
      started.workflow_type.map (·.name) == some sameBuildWorkflowType.name &&
      started.identity == sameBuildWorkerIdentity)
    "same-build provenance History start identity changed"
  let some timer := history.events[4]?
    | fail "same-build provenance History omitted its Timer start"
  let some (.timer_started_event_attributes timerStarted) := timer.attributes
    | fail "same-build provenance History Timer attributes changed"
  expect (timerStarted.timer_id == "same-build-timer" &&
      timerStarted.start_to_fire_timeout.map (·.seconds) == some 1)
    "same-build provenance History Timer identity or duration changed"
  for index in #[3, 8] do
    let some completed := history.events[index]?
      | fail "same-build provenance History omitted a Workflow Task completion"
    let some (.workflow_task_completed_event_attributes attributes) :=
        completed.attributes
      | fail "same-build provenance Workflow Task completion attributes changed"
    expect (attributes.identity == sameBuildWorkerIdentity)
      "same-build provenance Workflow Task worker identity changed"
  let some firstCompletion := history.events[3]?
    | fail "same-build provenance History omitted its first Workflow Task completion"
  let some (.workflow_task_completed_event_attributes firstAttributes) :=
      firstCompletion.attributes
    | fail "same-build provenance first Workflow Task attributes changed"
  expect (firstAttributes.sdk_metadata.any fun metadata =>
      metadata.sdk_name == "temporal-sdk-lean" &&
        metadata.sdk_version == "0.1.0")
    "same-build provenance History did not record the producing Lean SDK"

private def testGoSdkHistoryProvenance (encoded : ByteArray) : IO Unit := do
  let history ← match
      _root_.temporal.api.history.v1.History.decode encoded with
    | .ok history => pure history
    | .error error =>
        fail s!"Go SDK provenance History did not decode: {repr error}"
  expect (history.events.size == 10)
    "Go SDK provenance History event count changed"
  let some first := history.events[0]?
    | fail "Go SDK provenance History omitted its start event"
  let some (.workflow_execution_started_event_attributes started) :=
      first.attributes
    | fail "Go SDK provenance History start attributes changed"
  expect (started.workflow_id == goSdkExecution.workflow_id &&
      started.original_execution_run_id == goSdkExecution.run_id &&
      started.first_execution_run_id == goSdkExecution.run_id &&
      started.workflow_type.map (·.name) == some goSdkWorkflowType.name &&
      started.task_queue.map (·.name) == some "temporal-sdk-lean-conformance")
    "Go SDK provenance History start identity changed"
  let some timer := history.events[4]?
    | fail "Go SDK provenance History omitted its Timer start"
  let some (.timer_started_event_attributes timerStarted) := timer.attributes
    | fail "Go SDK provenance History Timer attributes changed"
  expect (timerStarted.timer_id == "5" &&
      timerStarted.start_to_fire_timeout.map (·.seconds) == some 1)
    "Go SDK provenance History Timer identity or duration changed"
  let some firstCompletion := history.events[3]?
    | fail "Go SDK provenance History omitted its first Workflow Task completion"
  let some (.workflow_task_completed_event_attributes attributes) :=
      firstCompletion.attributes
    | fail "Go SDK provenance Workflow Task completion attributes changed"
  expect (attributes.sdk_metadata.any fun metadata =>
      metadata.sdk_name == "temporal-go" && metadata.sdk_version == "1.47.0")
    "Go SDK provenance History did not record its producing SDK"

private def testGoActivityHistoryProvenance (encoded : ByteArray) : IO Unit := do
  let history ← match _root_.temporal.api.history.v1.History.decode encoded with
    | .ok history => pure history
    | .error error =>
        fail s!"Go SDK Activity History did not decode: {repr error}"
  expect (history.events.size == 11)
    "Go SDK Activity History event count changed"
  let some first := history.events[0]?
    | fail "Go SDK Activity History omitted its start event"
  let some (.workflow_execution_started_event_attributes started) :=
      first.attributes
    | fail "Go SDK Activity History start attributes changed"
  expect (started.workflow_id == goActivityExecution.workflow_id &&
      started.original_execution_run_id == goActivityExecution.run_id &&
      started.first_execution_run_id == goActivityExecution.run_id &&
      started.workflow_type.map (·.name) == some goActivityWorkflowType.name)
    "Go SDK Activity History execution identity changed"
  let some scheduled := history.events[4]?
    | fail "Go SDK Activity History omitted Activity scheduling"
  let some (.activity_task_scheduled_event_attributes attributes) :=
      scheduled.attributes
    | fail "Go SDK Activity scheduled attributes changed"
  expect (attributes.activity_id == "go-activity" &&
      attributes.activity_type.map (·.name) ==
        some "LeanConformanceGoActivityHandlerA8750ab" &&
      attributes.task_queue.map (·.name) == some "temporal-sdk-lean-conformance" &&
      attributes.start_to_close_timeout.map (·.seconds) == some 10)
    "Go SDK Activity identity, routing, or timeout changed"
  let some completion := history.events[3]?
    | fail "Go SDK Activity History omitted Workflow Task completion"
  let some (.workflow_task_completed_event_attributes completed) :=
      completion.attributes
    | fail "Go SDK Activity Workflow Task completion attributes changed"
  expect (completed.sdk_metadata.any fun metadata =>
      metadata.sdk_name == "temporal-go" && metadata.sdk_version == "1.47.0")
    "Go SDK Activity History omitted producer SDK metadata"

private def testGoChildHistoryProvenance (encoded : ByteArray) : IO Unit := do
  let history ← match _root_.temporal.api.history.v1.History.decode encoded with
    | .ok history => pure history
    | .error error => fail s!"Go SDK Child History did not decode: {repr error}"
  expect (history.events.size == 14)
    "Go SDK Child History event count changed"
  let some first := history.events[0]?
    | fail "Go SDK Child History omitted its start event"
  let some (.workflow_execution_started_event_attributes started) :=
      first.attributes
    | fail "Go SDK Child History start attributes changed"
  expect (started.workflow_id == goChildExecution.workflow_id &&
      started.original_execution_run_id == goChildExecution.run_id &&
      started.first_execution_run_id == goChildExecution.run_id &&
      started.workflow_type.map (·.name) == some goChildWorkflowType.name)
    "Go SDK Child parent execution identity changed"
  let some initiated := history.events[4]?
    | fail "Go SDK Child History omitted Child initiation"
  let some (.start_child_workflow_execution_initiated_event_attributes child) :=
      initiated.attributes
    | fail "Go SDK Child initiation attributes changed"
  expect (child.workflow_id ==
        "temporal-sdk-lean-conformance-go-child-run-a8750ab-20260811" &&
      child.workflow_type.map (·.name) ==
        some "LeanConformanceGoChildHandlerA8750ab" &&
      child.task_queue.map (·.name) == some "temporal-sdk-lean-conformance")
    "Go SDK Child identity or routing changed"
  let some childStarted := history.events[5]?
    | fail "Go SDK Child History omitted Child start"
  let some (.child_workflow_execution_started_event_attributes childStart) :=
      childStarted.attributes
    | fail "Go SDK Child start attributes changed"
  expect (childStart.workflow_execution.any fun execution =>
      execution.workflow_id == child.workflow_id &&
      execution.run_id == "019ff0c4-1215-7e5d-9e77-2bdbbc1b3012")
    "Go SDK Child exact run identity changed"
  let some completion := history.events[3]?
    | fail "Go SDK Child History omitted Workflow Task completion"
  let some (.workflow_task_completed_event_attributes completed) :=
      completion.attributes
    | fail "Go SDK Child Workflow Task completion attributes changed"
  expect (completed.sdk_metadata.any fun metadata =>
      metadata.sdk_name == "temporal-go" && metadata.sdk_version == "1.47.0" &&
      metadata.lang_used_flags.contains
        SdkMetadata.temporalGoProtocolMessageCommand &&
      metadata.lang_used_flags.contains
        SdkMetadata.temporalGoMemoUserDataConverter)
    "Go SDK Child History omitted producer SDK metadata"

private def testGoSignalHistoryProvenance (encoded : ByteArray) : IO Unit := do
  let history ← match _root_.temporal.api.history.v1.History.decode encoded with
    | .ok history => pure history
    | .error error => fail s!"Go SDK Signal History did not decode: {repr error}"
  expect (history.events.size == 10)
    "Go SDK Signal History event count changed"
  let some first := history.events[0]?
    | fail "Go SDK Signal History omitted its start event"
  let some (.workflow_execution_started_event_attributes started) :=
      first.attributes
    | fail "Go SDK Signal History start attributes changed"
  expect (started.workflow_id == goSignalExecution.workflow_id &&
      started.original_execution_run_id == goSignalExecution.run_id &&
      started.first_execution_run_id == goSignalExecution.run_id &&
      started.workflow_type.map (·.name) == some goSignalWorkflowType.name)
    "Go SDK Signal sender execution identity changed"
  let some initiated := history.events[4]?
    | fail "Go SDK Signal History omitted Signal initiation"
  let some (.signal_external_workflow_execution_initiated_event_attributes
      signal) := initiated.attributes
    | fail "Go SDK Signal initiation attributes changed"
  expect (signal.workflow_execution.any fun execution =>
      execution.workflow_id ==
        "temporal-sdk-lean-conformance-go-signal-target-a8750ab-20260811" &&
      execution.run_id.isEmpty && signal.signal_name ==
        "lean-conformance-signal" && signal.control == "5")
    "Go SDK Signal target, name, or command control changed"
  let some acknowledged := history.events[5]?
    | fail "Go SDK Signal History omitted Signal acknowledgment"
  let some (.external_workflow_execution_signaled_event_attributes ack) :=
      acknowledged.attributes
    | fail "Go SDK Signal acknowledgment attributes changed"
  expect (ack.initiated_event_id == 5 && ack.control == "5" &&
      ack.workflow_execution.any fun execution =>
        execution.workflow_id ==
          "temporal-sdk-lean-conformance-go-signal-target-a8750ab-20260811" &&
        execution.run_id.isEmpty)
    "Go SDK Signal acknowledgment identity changed"
  let some completion := history.events[3]?
    | fail "Go SDK Signal History omitted Workflow Task completion"
  let some (.workflow_task_completed_event_attributes completed) :=
      completion.attributes
    | fail "Go SDK Signal Workflow Task completion attributes changed"
  expect (completed.sdk_metadata.any fun metadata =>
      metadata.sdk_name == "temporal-go" && metadata.sdk_version == "1.47.0" &&
      metadata.lang_used_flags.contains
        SdkMetadata.temporalGoProtocolMessageCommand)
    "Go SDK Signal History omitted producer SDK metadata"

private def testGoCancelHistoryProvenance (encoded : ByteArray) : IO Unit := do
  let history ← match _root_.temporal.api.history.v1.History.decode encoded with
    | .ok history => pure history
    | .error error =>
        fail s!"Go SDK cancellation History did not decode: {repr error}"
  expect (history.events.size == 10)
    "Go SDK cancellation History event count changed"
  let some first := history.events[0]?
    | fail "Go SDK cancellation History omitted its start event"
  let some (.workflow_execution_started_event_attributes started) :=
      first.attributes
    | fail "Go SDK cancellation History start attributes changed"
  expect (started.workflow_id == goCancelExecution.workflow_id &&
      started.original_execution_run_id == goCancelExecution.run_id &&
      started.first_execution_run_id == goCancelExecution.run_id &&
      started.workflow_type.map (·.name) == some goCancelWorkflowType.name)
    "Go SDK cancellation sender execution identity changed"
  let targetWorkflowId :=
    "temporal-sdk-lean-conformance-go-cancel-target-a8750ab-20260811"
  let targetRunId := "019ff0d2-1254-7322-846c-c7ebd1f2902e"
  let some initiated := history.events[4]?
    | fail "Go SDK cancellation History omitted initiation"
  let some
      (.request_cancel_external_workflow_execution_initiated_event_attributes
        cancellation) := initiated.attributes
    | fail "Go SDK cancellation initiation attributes changed"
  expect (cancellation.workflow_execution.any fun execution =>
      execution.workflow_id == targetWorkflowId &&
      execution.run_id == targetRunId && cancellation.control == "5")
    "Go SDK cancellation target or command control changed"
  let some acknowledged := history.events[5]?
    | fail "Go SDK cancellation History omitted acknowledgment"
  let some (.external_workflow_execution_cancel_requested_event_attributes ack) :=
      acknowledged.attributes
    | fail "Go SDK cancellation acknowledgment attributes changed"
  expect (ack.initiated_event_id == 5 &&
      ack.workflow_execution.any fun execution =>
        execution.workflow_id == targetWorkflowId &&
        execution.run_id == targetRunId)
    "Go SDK cancellation acknowledgment identity changed"
  let some completion := history.events[3]?
    | fail "Go SDK cancellation History omitted Workflow Task completion"
  let some (.workflow_task_completed_event_attributes completed) :=
      completion.attributes
    | fail "Go SDK cancellation Workflow Task completion attributes changed"
  expect (completed.sdk_metadata.any fun metadata =>
      metadata.sdk_name == "temporal-go" && metadata.sdk_version == "1.47.0" &&
      metadata.lang_used_flags.contains
        SdkMetadata.temporalGoProtocolMessageCommand)
    "Go SDK cancellation History omitted producer SDK metadata"

private def testGoContinueHistoryProvenance (encoded : ByteArray) : IO Unit := do
  let history ← match _root_.temporal.api.history.v1.History.decode encoded with
    | .ok history => pure history
    | .error error =>
        fail s!"Go SDK Continue-As-New History did not decode: {repr error}"
  expect (history.events.size == 5)
    "Go SDK Continue-As-New History event count changed"
  let some first := history.events[0]?
    | fail "Go SDK Continue-As-New History omitted its start event"
  let some (.workflow_execution_started_event_attributes started) :=
      first.attributes
    | fail "Go SDK Continue-As-New History start attributes changed"
  expect (started.workflow_id == goContinueExecution.workflow_id &&
      started.original_execution_run_id == goContinueExecution.run_id &&
      started.first_execution_run_id == goContinueExecution.run_id &&
      started.workflow_type.map (·.name) == some goContinueWorkflowType.name)
    "Go SDK Continue-As-New first-run identity changed"
  let some terminal := history.events[4]?
    | fail "Go SDK Continue-As-New History omitted its terminal event"
  let some (.workflow_execution_continued_as_new_event_attributes continued) :=
      terminal.attributes
    | fail "Go SDK Continue-As-New terminal attributes changed"
  let some input := continued.input
    | fail "Go SDK Continue-As-New terminal input was omitted"
  let some payload := input.payloads[0]?
    | fail "Go SDK Continue-As-New terminal input payload was omitted"
  expect (continued.new_execution_run_id ==
        "43f21d89-915a-4fe8-a72e-93e5a2440137" &&
      continued.workflow_type.map (·.name) == some goContinueWorkflowType.name &&
      continued.task_queue.map (·.name) ==
        some "temporal-sdk-lean-conformance" &&
      continued.workflow_task_timeout.map (·.seconds) == some 10 &&
      payload.metadata.get? "encoding" == some "json/plain".toUTF8 &&
      payload.data == "true".toUTF8)
    "Go SDK Continue-As-New successor identity or input changed"
  let some completion := history.events[3]?
    | fail "Go SDK Continue-As-New History omitted Workflow Task completion"
  let some (.workflow_task_completed_event_attributes completed) :=
      completion.attributes
    | fail "Go SDK Continue-As-New Workflow Task completion attributes changed"
  expect (completed.sdk_metadata.any fun metadata =>
      metadata.sdk_name == "temporal-go" && metadata.sdk_version == "1.47.0" &&
      metadata.lang_used_flags.contains
        SdkMetadata.temporalGoProtocolMessageCommand)
    "Go SDK Continue-As-New History omitted producer SDK metadata"

private def testPersistedTimerReplay
    (label temporalNamespace timerId : String)
    (execution : Activation.WorkflowExecution)
    (workflowType : Engine.WireWorkflowType)
    (encoded : ByteArray) (summary : String := "") : IO Unit := do
  let result ← match (timerRegistration timerId summary).replayClosedProto
      temporalNamespace execution workflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
    | .ok result => pure result
    | .error error =>
        fail s!"persisted {label} Timer History failed replay: {repr error}"
  expect (result.activationCount == 2 && result.terminalEventId == 10)
    s!"persisted {label} Timer History activation or terminal boundary changed"
  expect (result.finalState.terminalSelected &&
      result.finalState.pendingUpdates.isEmpty)
    s!"persisted {label} Timer History did not leave the deterministic frontend settled"
  expect (result.finalStore.timers.size == 1 &&
      result.finalStore.pendingJobs.isEmpty &&
      Machine.Store.commandPlanSize result.finalStore == 0)
    s!"persisted {label} Timer History did not leave the Timer machine store settled"
  match result.finalStore.terminal with
  | .closed close =>
      expect (close.family == .completed && close.eventId == 10)
        s!"persisted {label} Timer History terminal machine result changed"
  | _ => fail s!"persisted {label} Timer History did not close the terminal machine"
  expect (result.matchedCommands.map (fun matched => matched.eventId) ==
      #[5, 10] &&
      result.matchedCommands.map (fun matched => matched.kind) ==
        #[.startTimer, .completeWorkflow])
    s!"persisted {label} Timer History command matches changed"

private def testPersistedGoActivityReplay (encoded : ByteArray) : IO Unit := do
  let result ← match goActivityRegistration.replayClosedProto "default"
      goActivityExecution goActivityWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
    | .ok result => pure result
    | .error error =>
        fail s!"persisted Go SDK Activity History failed replay: {repr error}"
  expect (result.activationCount == 2 && result.terminalEventId == 11 &&
      result.finalState.terminalSelected &&
      result.finalStore.activities.size == 1 &&
      result.finalStore.pendingJobs.isEmpty &&
      Machine.Store.commandPlanSize result.finalStore == 0)
    "persisted Go SDK Activity History did not settle the engine"
  match result.finalStore.terminal with
  | .closed close =>
      expect (close.family == .completed && close.eventId == 11)
        "persisted Go SDK Activity terminal machine result changed"
  | _ => fail "persisted Go SDK Activity did not close the terminal machine"
  expect (result.matchedCommands.map (·.eventId) == #[5, 11] &&
      result.matchedCommands.map (·.kind) ==
        #[.scheduleActivity, .completeWorkflow])
    "persisted Go SDK Activity command matches changed"

private def testChangedActivityWorkflowNondeterminism
    (encoded : ByteArray) : IO Unit := do
  match (timerRegistration "changed-timer").replayClosedProto "default"
      goActivityExecution goActivityWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
  | .error (.replay (.commandReplay (.commandKindMismatch
      5 0 .startTimer .scheduleActivity))) => pure ()
  | .error error =>
      fail s!"changed Go SDK Activity nondeterminism error changed: {repr error}"
  | .ok _ => fail "a changed Timer Workflow replayed against Go SDK Activity History"

private def testPersistedGoChildReplay (encoded : ByteArray) : IO Unit := do
  let result ← match goChildRegistration.replayClosedProto "default"
      goChildExecution goChildWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
    | .ok result => pure result
    | .error error =>
        fail s!"persisted Go SDK Child History failed replay: {repr error}"
  expect (result.activationCount == 3 && result.terminalEventId == 14 &&
      result.finalState.terminalSelected &&
      result.finalStore.children.size == 1 &&
      result.finalStore.pendingJobs.isEmpty &&
      Machine.Store.commandPlanSize result.finalStore == 0)
    "persisted Go SDK Child History did not settle the engine"
  match result.finalStore.terminal with
  | .closed close =>
      expect (close.family == .completed && close.eventId == 14)
        "persisted Go SDK Child terminal machine result changed"
  | _ => fail "persisted Go SDK Child did not close the terminal machine"
  expect (result.matchedCommands.map (·.eventId) == #[5, 14] &&
      result.matchedCommands.map (·.kind) ==
        #[.startChildWorkflow, .completeWorkflow])
    "persisted Go SDK Child command matches changed"

private def testChangedChildWorkflowNondeterminism
    (encoded : ByteArray) : IO Unit := do
  match (timerRegistration "changed-timer").replayClosedProto "default"
      goChildExecution goChildWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
  | .error (.replay (.commandReplay (.commandKindMismatch
      5 0 .startTimer .startChildWorkflow))) => pure ()
  | .error error =>
      fail s!"changed Go SDK Child nondeterminism error changed: {repr error}"
  | .ok _ => fail "a changed Timer Workflow replayed against Go SDK Child History"

private def testPersistedGoSignalReplay (encoded : ByteArray) : IO Unit := do
  let result ← match goSignalRegistration.replayClosedProto "default"
      goSignalExecution goSignalWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
    | .ok result => pure result
    | .error error =>
        fail s!"persisted Go SDK Signal History failed replay: {repr error}"
  expect (result.activationCount == 2 && result.terminalEventId == 10 &&
      result.finalState.terminalSelected &&
      result.finalStore.externalSignals.size == 1 &&
      result.finalStore.pendingJobs.isEmpty &&
      Machine.Store.commandPlanSize result.finalStore == 0)
    "persisted Go SDK Signal History did not settle the engine"
  match result.finalStore.terminal with
  | .closed close =>
      expect (close.family == .completed && close.eventId == 10)
        "persisted Go SDK Signal terminal machine result changed"
  | _ => fail "persisted Go SDK Signal did not close the terminal machine"
  expect (result.matchedCommands.map (·.eventId) == #[5, 10] &&
      result.matchedCommands.map (·.kind) ==
        #[.signalExternalWorkflow, .completeWorkflow])
    "persisted Go SDK Signal command matches changed"

private def testChangedSignalWorkflowNondeterminism
    (encoded : ByteArray) : IO Unit := do
  match (timerRegistration "changed-timer").replayClosedProto "default"
      goSignalExecution goSignalWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
  | .error (.replay (.commandReplay (.commandKindMismatch
      5 0 .startTimer .signalExternalWorkflow))) => pure ()
  | .error error =>
      fail s!"changed Go SDK Signal nondeterminism error changed: {repr error}"
  | .ok _ => fail "a changed Timer Workflow replayed against Go SDK Signal History"

private def testPersistedGoCancelReplay (encoded : ByteArray) : IO Unit := do
  let result ← match goCancelRegistration.replayClosedProto "default"
      goCancelExecution goCancelWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
    | .ok result => pure result
    | .error error =>
        fail s!"persisted Go SDK cancellation History failed replay: {repr error}"
  expect (result.activationCount == 2 && result.terminalEventId == 10 &&
      result.finalState.terminalSelected &&
      result.finalStore.externalCancels.size == 1 &&
      result.finalStore.pendingJobs.isEmpty &&
      Machine.Store.commandPlanSize result.finalStore == 0)
    "persisted Go SDK cancellation History did not settle the engine"
  match result.finalStore.terminal with
  | .closed close =>
      expect (close.family == .completed && close.eventId == 10)
        "persisted Go SDK cancellation terminal machine result changed"
  | _ => fail "persisted Go SDK cancellation did not close the terminal machine"
  expect (result.matchedCommands.map (·.eventId) == #[5, 10] &&
      result.matchedCommands.map (·.kind) ==
        #[.requestCancelExternalWorkflow, .completeWorkflow])
    "persisted Go SDK cancellation command matches changed"

private def testChangedCancelWorkflowNondeterminism
    (encoded : ByteArray) : IO Unit := do
  let changed : Registered Unit Unit := {
    timerRegistration "changed-timer" with
    inputCodec := { unitCodec with decode := fun _ => pure () }
  }
  match changed.replayClosedProto "default"
      goCancelExecution goCancelWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
  | .error (.replay (.commandReplay (.commandKindMismatch
      5 0 .startTimer .requestCancelExternalWorkflow))) => pure ()
  | .error error =>
      fail s!"changed Go SDK cancellation nondeterminism error changed: {repr error}"
  | .ok _ =>
      fail "a changed Timer Workflow replayed against Go SDK cancellation History"

private def testPersistedGoContinueReplay (encoded : ByteArray) : IO Unit := do
  let result ← match goContinueRegistration.replayClosedProto "default"
      goContinueExecution goContinueWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
    | .ok result => pure result
    | .error error =>
        fail s!"persisted Go SDK Continue-As-New History failed replay: {repr error}"
  expect (result.activationCount == 1 && result.terminalEventId == 5 &&
      result.finalState.terminalSelected &&
      result.finalStore.pendingJobs.isEmpty &&
      Machine.Store.commandPlanSize result.finalStore == 0)
    "persisted Go SDK Continue-As-New History did not settle the engine"
  match result.finalStore.terminal with
  | .closed close =>
      expect (close.family == .continuedAsNew && close.eventId == 5)
        "persisted Go SDK Continue-As-New terminal machine result changed"
  | _ => fail "persisted Go SDK Continue-As-New did not close the terminal machine"
  expect (result.matchedCommands.map (·.eventId) == #[5] &&
      result.matchedCommands.map (·.kind) == #[.continueAsNew])
    "persisted Go SDK Continue-As-New command matches changed"

private def testChangedContinueWorkflowNondeterminism
    (encoded : ByteArray) : IO Unit := do
  let changed : Registered Unit Unit := {
    changedRegistration with
    inputCodec := { unitCodec with decode := fun _ => pure () }
  }
  match changed.replayClosedProto "default" goContinueExecution
      goContinueWorkflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
  | .error (.replay (.commandReplay (.commandKindMismatch
      5 0 .scheduleActivity .continueAsNew))) => pure ()
  | .error error =>
      fail s!"changed Go SDK Continue-As-New nondeterminism error changed: {repr error}"
  | .ok _ =>
      fail "a changed Activity Workflow replayed against Go SDK Continue-As-New History"

private def testChangedWorkflowNondeterminism
    (label temporalNamespace : String)
    (execution : Activation.WorkflowExecution)
    (workflowType : Engine.WireWorkflowType)
    (encoded : ByteArray) : IO Unit := do
  match changedRegistration.replayClosedProto temporalNamespace
      execution workflowType encoded {
        maxMessageBytes := 4096
        maxRecursionDepth := 64
      } with
  | .error (.replay (.commandReplay (.commandKindMismatch
      5 0 .scheduleActivity .startTimer))) => pure ()
  | .error error =>
      fail s!"changed {label} Workflow nondeterminism error changed: {repr error}"
  | .ok _ =>
      fail s!"a changed Activity Workflow replayed against persisted {label} Timer History"

def runTests : IO Unit := do
  let digests ← testManifest
  let upstream ← loadHistoryBytes
    "sdk-core-e3f54276-timer.history.pb.hex" 711 digests.upstream
  testPersistedTimerReplay "SDK Core" "default" "0"
    upstreamExecution upstreamWorkflowType upstream
  testChangedWorkflowNondeterminism "SDK Core" "default"
    upstreamExecution upstreamWorkflowType upstream
  let sameBuild ← loadHistoryBytes
    "temporal-sdk-lean-df3508b-timer.history.pb.hex" 1102
    digests.sameBuild
  testSameBuildHistoryProvenance sameBuild
  testPersistedTimerReplay "same-build Lean" "default" "same-build-timer"
    sameBuildExecution sameBuildWorkflowType sameBuild
  testChangedWorkflowNondeterminism "same-build Lean" "default"
    sameBuildExecution sameBuildWorkflowType sameBuild
  let goSdk ← loadHistoryBytes
    "temporal-sdk-go-a8750ab-timer.history.pb.hex" 1080 digests.goSdk
  testGoSdkHistoryProvenance goSdk
  testPersistedTimerReplay "Go SDK" "default" "5"
    goSdkExecution goSdkWorkflowType goSdk "Sleep"
  testChangedWorkflowNondeterminism "Go SDK" "default"
    goSdkExecution goSdkWorkflowType goSdk
  let goActivity ← loadHistoryBytes
    "temporal-sdk-go-a8750ab-activity.history.pb.hex" 1329 digests.goActivity
  testGoActivityHistoryProvenance goActivity
  testPersistedGoActivityReplay goActivity
  testChangedActivityWorkflowNondeterminism goActivity
  let goChild ← loadHistoryBytes
    "temporal-sdk-go-a8750ab-child.history.pb.hex" 2014 digests.goChild
  testGoChildHistoryProvenance goChild
  testPersistedGoChildReplay goChild
  testChangedChildWorkflowNondeterminism goChild
  let goSignal ← loadHistoryBytes
    "temporal-sdk-go-a8750ab-signal.history.pb.hex" 1339 digests.goSignal
  testGoSignalHistoryProvenance goSignal
  testPersistedGoSignalReplay goSignal
  testChangedSignalWorkflowNondeterminism goSignal
  let goCancel ← loadHistoryBytes
    "temporal-sdk-go-a8750ab-cancel.history.pb.hex" 1425 digests.goCancel
  testGoCancelHistoryProvenance goCancel
  testPersistedGoCancelReplay goCancel
  testChangedCancelWorkflowNondeterminism goCancel
  let goContinue ← loadHistoryBytes
    "temporal-sdk-go-a8750ab-continue.history.pb.hex" 823 digests.goContinue
  testGoContinueHistoryProvenance goContinue
  testPersistedGoContinueReplay goContinue
  testChangedContinueWorkflowNondeterminism goContinue
  IO.println "Temporal persisted History replay conformance tests passed"

end Temporal.Test.SavedHistoryReplay

def main : IO Unit :=
  Temporal.Test.SavedHistoryReplay.runTests
