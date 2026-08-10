import Temporal.Payloads

namespace Temporal.Test.Payloads

open Temporal.Payloads

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit := do
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def expectError
    (actual : Except Error α) (expected : Error) (detail : String) :
    IO Unit :=
  match actual with
  | .error error => expectEq error expected detail
  | .ok _ => fail s!"{detail}: invalid payload was accepted"

private def expectOk [BEq α] [Repr α]
    (actual : Except Error α) (expected : α) (detail : String) : IO Unit :=
  match actual with
  | .ok value => expectEq value expected detail
  | .error error => fail s!"{detail}: valid payload was rejected: {repr error}"

/-!
Fixture schema exercising every generic accessor: a positional launch input
(positive/nonnegative integers, strings, an optional string, a string array,
and a closed tagged object) plus a structured result with an `Int32`-bounded
optional field.  The codecs below are exactly what an application implements
against the SDK's typed-codec seam.
-/

private inductive Origin where
  | unknown
  | scriptFile (file : String) (line : UInt32)
deriving BEq, Repr

private structure LaunchInput where
  launchId : UInt64
  displayName : String
  note : Option String
  command : Array String
  origin : Origin
  timeoutMs : UInt64
deriving BEq, Repr

private def originJson : Origin → String
  | .unknown => "{\"kind\":\"unknown\"}"
  | .scriptFile file line =>
      "{\"kind\":\"script_file\",\"file\":" ++ jsonString file ++
        ",\"line\":" ++ toString line ++ "}"

private def decodeOriginAt
    (payloads : Array Payload) (index : Nat) : Except Error Origin := do
  let some payload := payloads[index]?
    | throw (.invalidType index "origin")
  let value ← valueOfPayload payload index
  match objectString? value "kind" with
  | some "unknown" =>
      unless exactFieldNames value #["kind"] do
        throw (.invalidType index "origin")
      pure .unknown
  | some "script_file" =>
      unless exactFieldNames value #["kind", "file", "line"] do
        throw (.invalidType index "origin")
      let some file := objectString? value "file"
        | throw (.invalidType index "origin")
      let some line := objectInteger? value "line"
        | throw (.invalidType index "origin")
      if line < 0 || signedInt32Maximum < line then
        throw (.outOfRange index "origin")
      pure (.scriptFile file (UInt32.ofNat line.toNat))
  | _ => throw (.invalidType index "origin")

private def launchCodec : Codec LaunchInput := {
  encode := fun input => {
    payloads := #[
      integerPayload (Int.ofNat input.launchId.toNat),
      stringPayload input.displayName,
      optionalStringPayload input.note,
      stringArrayPayload input.command,
      jsonPayload (originJson input.origin),
      integerPayload (Int.ofNat input.timeoutMs.toNat)
    ]
  }
  decode := fun input => do
    if input.payloads.size != 6 then
      throw (.payloadCount "LaunchActivity" 6 input.payloads.size)
    pure {
      launchId := ← positiveInt64At input.payloads 0 "launchId"
      displayName := ← stringAt input.payloads 1 "displayName"
      note := ← optionalStringAt input.payloads 2 "note"
      command := ← stringArrayAt input.payloads 3 "command"
      origin := ← decodeOriginAt input.payloads 4
      timeoutMs := ← nonnegativeInt64At input.payloads 5 "timeoutMs"
    }
}

private inductive RunStatus where
  | completed
  | failed
deriving BEq, Repr

private structure RunResult where
  status : RunStatus
  exitCode : Option Int32
  detail : String
deriving BEq, Repr

private def statusJson : RunStatus → String
  | .completed => "\"completed\""
  | .failed => "\"failed\""

private def exitCodeJson : Option Int32 → String
  | none => "null"
  | some value => toString value

private def resultCodec : Codec RunResult := {
  encode := fun result => {
    payloads := #[jsonPayload <|
      "{\"status\":" ++ statusJson result.status ++
      ",\"exitCode\":" ++ exitCodeJson result.exitCode ++
      ",\"detail\":" ++ jsonString result.detail ++ "}"]
  }
  decode := fun payloads => do
    let value ← singleValue payloads "run result"
    let status ←
      match objectString? value "status" with
      | some "completed" => pure RunStatus.completed
      | some "failed" => pure RunStatus.failed
      | _ => throw (.invalidResult "status")
    let exitCode ←
      match objectField? value "exitCode" with
      | some .null => pure none
      | some _ =>
          let integer ← requiredInteger value "exitCode"
          if integer < signedInt32Minimum || signedInt32Maximum < integer then
            throw (.invalidResult "exitCode")
          pure (some (Int32.ofInt integer))
      | none => throw (.invalidResult "exitCode")
    pure {
      status
      exitCode
      detail := ← requiredString value "detail"
    }
}

private def validInput : LaunchInput := {
  launchId := 41
  displayName := "baseline"
  note := some "first attempt"
  command := #["python3", "train.py", "a\u0000b"]
  origin := .scriptFile "train.py" 19
  timeoutMs := 108_000_000
}

private def documents (payloads : Payloads) : IO (Array (Option String)) :=
  payloads.payloads.mapM fun payload => do
    expectEq payload.metadata.size 1
      "an encoded argument carried unexpected metadata"
    match payload.metadata.get? "encoding" with
    | some encoding =>
        if encoding == jsonPlainEncoding.toUTF8 then
          match String.fromUTF8? payload.data with
          | some document => pure (some document)
          | none => fail "a generated JSON argument was not UTF-8"
        else if encoding == binaryNullEncoding.toUTF8 then
          expect payload.data.isEmpty
            "a binary/null argument carried nonempty data"
          pure none
        else
          fail "an encoded argument used an unsupported encoding"
    | none => fail "an encoded argument omitted its encoding"

private def testExactInputEnvelope : IO Unit := do
  let actual ← documents (launchCodec.encode validInput)
  let expected : Array (Option String) := #[
    some "41",
    some "\"baseline\"",
    some "\"first attempt\"",
    some "[\"python3\",\"train.py\",\"a\\u0000b\"]",
    some "{\"kind\":\"script_file\",\"file\":\"train.py\",\"line\":19}",
    some "108000000"
  ]
  expectEq actual expected
    "the positional arguments changed order or JSON shape"

  let absent ← documents (launchCodec.encode { validInput with note := none })
  expectEq absent[2]? (some none)
    "absent optional binary/null encoding changed"

  let escaped ← documents (launchCodec.encode {
    validInput with
    displayName := "name \"quoted\"\nline"
    origin := .scriptFile "note\"book.py" 7
  })
  expectEq escaped[1]? (some (some "\"name \\\"quoted\\\"\\nline\""))
    "string escaping in generated JSON changed"
  expectEq escaped[4]?
    (some (some "{\"kind\":\"script_file\",\"file\":\"note\\\"book.py\",\"line\":7}"))
    "tagged object JSON or escaping changed"

private def testRoundTrip : IO Unit := do
  expectOk (launchCodec.decode (launchCodec.encode validInput)) validInput
    "launch input round trip or NUL preservation changed"
  let unknown := { validInput with origin := Origin.unknown, note := none }
  expectOk (launchCodec.decode (launchCodec.encode unknown)) unknown
    "unknown-origin launch input round trip changed"

private def replaceAt
    (input : LaunchInput) (index : Nat) (payload : Payload) : Payloads :=
  { payloads := (launchCodec.encode input).payloads.set! index payload }

private def testMalformedInputs : IO Unit := do
  expectError (launchCodec.decode { payloads := #[] })
    (.payloadCount "LaunchActivity" 6 0)
    "wrong argument arity"

  let extraMetadata : Payload := {
    metadata := ({} : Std.HashMap String ByteArray)
      |>.insert "encoding" binaryNullEncoding.toUTF8
      |>.insert "extra" "value".toUTF8
    data := ByteArray.empty
  }
  expectError (launchCodec.decode (replaceAt validInput 2 extraMetadata))
    (.invalidMetadata 2) "extra null-payload metadata"

  let invalidUtf8 : Payload := {
    metadata := ({} : Std.HashMap String ByteArray).insert
      "encoding" jsonPlainEncoding.toUTF8
    data := ByteArray.mk #[0xff]
  }
  expectError (launchCodec.decode (replaceAt validInput 1 invalidUtf8))
    (.invalidUtf8 1) "invalid UTF-8"

  expectError
    (launchCodec.decode (replaceAt validInput 1 (jsonPayload "{")))
    (.invalidJson 1) "malformed JSON document"

  expectError
    (launchCodec.decode (replaceAt validInput 0 (jsonPayload "41.0")))
    (.invalidType 0 "launchId") "floating integer token"
  expectError
    (launchCodec.decode
      (replaceAt validInput 0 (jsonPayload "9223372036854775808")))
    (.outOfRange 0 "launchId") "integer beyond the signed 64-bit range"
  expectError
    (launchCodec.decode (replaceAt validInput 0 (jsonPayload "0")))
    (.outOfRange 0 "launchId") "zero where a positive identifier is required"
  expectError
    (launchCodec.decode (replaceAt validInput 5 (jsonPayload "-1")))
    (.outOfRange 5 "timeoutMs") "negative where a nonnegative field is required"

  expectError
    (launchCodec.decode
      (replaceAt validInput 3 (jsonPayload "[\"python\",7]")))
    (.invalidType 3 "command") "non-string argv member"

  expectError
    (launchCodec.decode
      (replaceAt validInput 4
        (jsonPayload "{\"kind\":\"unknown\",\"extra\":true}")))
    (.invalidType 4 "origin") "unknown tagged-object property"

private def testResults : IO Unit := do
  let completed : RunResult := {
    status := .completed
    exitCode := some 0
    detail := ""
  }
  let failed : RunResult := {
    status := .failed
    exitCode := none
    detail := "timed out"
  }
  for result in #[completed, failed] do
    expectOk (resultCodec.decode (resultCodec.encode result)) result
      "run result round trip failed"

  let negative := resultCodec.encode {
    status := .failed
    exitCode := some (-3)
    detail := "exit code 3"
  }
  let some payload := negative.payloads[0]?
    | fail "encoded result omitted its payload"
  let some document := String.fromUTF8? payload.data
    | fail "encoded result was not UTF-8"
  expectEq document
    "{\"status\":\"failed\",\"exitCode\":-3,\"detail\":\"exit code 3\"}"
    "run result JSON changed"

  expectError
    (resultCodec.decode
      { payloads := #[jsonPayload
        "{\"status\":\"failed\",\"exitCode\":2147483648,\"detail\":\"x\"}"] })
    (.invalidResult "exitCode") "exit code beyond the signed 32-bit range"
  expectError
    (resultCodec.decode
      { payloads := #[jsonPayload
        "{\"status\":\"failed\",\"detail\":\"x\"}"] })
    (.invalidResult "exitCode") "missing structured result field"
  expectError
    (resultCodec.decode
      { payloads := #[jsonPayload
        "{\"status\":\"failed\",\"exitCode\":null,\"detail\":7}"] })
    (.invalidResult "detail") "wrongly typed structured result field"
  expectError
    (resultCodec.decode { payloads := #[] })
    (.payloadCount "run result" 1 0) "empty result payload list"
  expectError
    (resultCodec.decode { payloads := #[jsonPayload "{}", jsonPayload "{}"] })
    (.payloadCount "run result" 1 2) "multiple result payloads"

private def testLenientDocumentDecoding : IO Unit := do
  let lastWins := singleDocumentValue
    { payloads := #[jsonPayload <|
        "{\"root\":\"stale\",\"root\":\"/workspace\",\"detail\":\"done\\nnow\"," ++
        "\"ignored\":true}"] }
    "lenient result"
  match lastWins with
  | .ok value =>
      expectEq (objectString? value "root") (some "/workspace")
        "duplicate-key last-member-wins decoding changed"
      expectEq (objectString? value "detail") (some "done\nnow")
        "lenient document string decoding changed"
  | .error error => fail s!"valid lenient result was rejected: {repr error}"

  -- Extra metadata entries are tolerated on the lenient path.
  let extraMetadata : Payload := {
    metadata := ({} : Std.HashMap String ByteArray)
      |>.insert "encoding" jsonPlainEncoding.toUTF8
      |>.insert "messageType" "fixture".toUTF8
    data := "{\"root\":\"/workspace\"}".toUTF8
  }
  match singleDocumentValue { payloads := #[extraMetadata] } "lenient result" with
  | .ok value =>
      expectEq (objectString? value "root") (some "/workspace")
        "extra metadata was rejected by the lenient decoder"
  | .error error =>
      fail s!"lenient decoding rejected extra metadata: {repr error}"

  let expectLenientError (payload : Payload) (expected : Error)
      (detail : String) : IO Unit :=
    match singleDocumentValue { payloads := #[payload] } "lenient result" with
    | .error error => expectEq error expected detail
    | .ok _ => fail s!"{detail}: invalid payload was accepted"
  expectLenientError { metadata := {}, data := "{}".toUTF8 }
    (.missingEncoding 0) "missing result encoding was accepted"
  expectLenientError {
      metadata := ({} : Std.HashMap String ByteArray)
        |>.insert "encoding" "binary/plain".toUTF8
      data := "{}".toUTF8
    }
    (.unsupportedEncoding 0) "unsupported result encoding was accepted"
  expectLenientError {
      metadata := ({} : Std.HashMap String ByteArray)
        |>.insert "encoding" jsonPlainEncoding.toUTF8
      data := ByteArray.mk #[0xff]
    }
    (.invalidUtf8 0) "invalid result UTF-8 was accepted"
  expectLenientError (jsonPayload "{")
    (.invalidJson 0) "malformed result JSON was accepted"
  expectLenientError {
      metadata := ({} : Std.HashMap String ByteArray)
        |>.insert "encoding" jsonPlainEncoding.toUTF8
      data := ByteArray.mk <|
        Array.replicate (maximumJsonPayloadBytes + 1) (0x20 : UInt8)
    }
    (.tooLarge 0) "oversized result payload was accepted"

private def testFailureConversion : IO Unit := do
  let short := failureOf "activity body failed"
  expectEq short.«message» "activity body failed"
    "a bounded failure message was rewritten"
  let widened := String.join (List.replicate (maximumFailureBytes + 64) "a")
  let truncated := failureOf widened
  expect (truncated.«message».toUTF8.size <= maximumFailureBytes)
    "an oversized failure message escaped the settlement bound"
  expect (truncated.«message».endsWith "… [failure detail truncated]")
    "a truncated failure message lost its truncation marker"

  let structured := failureOfError <| ActivityError.application {
    «type» := "InventoryError"
    «message» := "inventory unavailable"
    nonRetryable := true
    details := some { payloads := #[stringPayload "sku-1"] }
    nextRetryDelay := some { seconds := 7, nanos := 8 }
  }
  match structured.failure_info with
  | some (.application_failure_info info) =>
      expect (structured.«message» == "inventory unavailable" &&
          info.«type» == "InventoryError" && info.non_retryable &&
          info.details.isSome &&
          info.next_retry_delay.map (·.seconds) == some 7 &&
          info.next_retry_delay.map (·.nanos) == some 8)
        "structured activity failure changed its canonical oneof"
  | _ => fail "structured activity failure omitted ApplicationFailureInfo"

  let canceled := failureOfError <| ActivityError.canceled
    (some { payloads := #[stringPayload "cleanup-complete"] })
  match canceled.failure_info with
  | some (.canceled_failure_info info) =>
      expect (canceled.«message» == "Activity cancelled" &&
          info.details.map (·.payloads.size) == some 1)
        "activity cancellation changed its canonical oneof or details"
  | _ => fail "activity cancellation omitted CanceledFailureInfo"

def run : IO Unit := do
  testExactInputEnvelope
  testRoundTrip
  testMalformedInputs
  testResults
  testLenientDocumentDecoding
  testFailureConversion
  IO.println "Temporal payload tests passed"

end Temporal.Test.Payloads

def main : IO Unit :=
  Temporal.Test.Payloads.run
