import Temporal.Memo

namespace Temporal.Test.Memo

open Temporal.Memo

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
  decode := fun payloads => do
    if payloads.payloads.size != 1 then
      throw (.payloadCount "Memo String" 1 payloads.payloads.size)
    pure (← Temporal.Payloads.stringAt payloads.payloads 0 "Memo String")
}

private def testValuesReadsAndUpdates : IO Unit := do
  let note ← getOk "Memo key failed" <| key "note" stringCodec
  let old ← getOk "old Memo value failed" <| note.value "old"
  let current ← getOk "current Memo value failed" <| note.value "current"
  let values := ofValues #[old, current]
  expect ((← getOk "Memo read failed" <| note.get values) == some "current")
    "typed Memo replacement or read changed its value"
  let updates := ofUpdates #[current.update, note.unset]
  let some payload := updates.fields.get? "note"
    | fail "typed Memo deletion was omitted"
  expect (isUnsetPayload payload &&
      (← getOk "deleted Memo read failed" <| note.get updates).isNone)
    "typed Memo deletion did not use the protobuf-default Payload"

private def testValidation : IO Unit := do
  match key " \t" stringCodec with
  | .error (.invalidKey " \t") => pure ()
  | _ => fail "blank typed Memo key was accepted"
  let zeroCodec : Temporal.Payloads.Codec Unit := {
    encode := fun _ => {}
    decode := fun _ => pure ()
  }
  let zero ← getOk "zero Memo key failed" <| key "zero" zeroCodec
  match zero.value () with
  | .error (.payloadCount "zero" 0) => pure ()
  | _ => fail "zero-payload Memo value was accepted"
  let manyCodec : Temporal.Payloads.Codec Unit := {
    encode := fun _ => { payloads := #[
      Temporal.Payloads.stringPayload "a", Temporal.Payloads.stringPayload "b"] }
    decode := fun _ => pure ()
  }
  let many ← getOk "many Memo key failed" <| key "many" manyCodec
  match many.value () with
  | .error (.payloadCount "many" 2) => pure ()
  | _ => fail "multi-payload Memo value was accepted"
  let defaultCodec : Temporal.Payloads.Codec Unit := {
    encode := fun _ => { payloads := #[{}] }
    decode := fun _ => pure ()
  }
  let default ← getOk "default Memo key failed" <| key "default" defaultCodec
  match default.value () with
  | .error (.reservedUnsetPayload "default") => pure ()
  | _ => fail "reserved Memo deletion payload was accepted as a value"

def run : IO Unit := do
  testValuesReadsAndUpdates
  testValidation
  IO.println "Temporal typed Memo tests passed"

end Temporal.Test.Memo

def main : IO Unit :=
  Temporal.Test.Memo.run
