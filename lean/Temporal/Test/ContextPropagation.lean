import Temporal.ContextPropagation
import Temporal.Payloads

namespace Temporal.Test.ContextPropagation

open Temporal.ContextPropagation

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def tracePropagator : Propagator String := {
  encode := fun traceId => pure <|
    (Std.HashMap.emptyWithCapacity 1).insert
      "trace-id" (Temporal.Payloads.stringPayload traceId)
  decode := fun fields => do
    let some payload := fields["trace-id"]?
      | throw "trace-id is absent"
    Temporal.Payloads.stringAt #[payload] 0 "trace context"
      |>.mapError fun error => toString (repr error)
}

private def payloadText (header : Header) (key : String) : IO String := do
  let some payload := header.fields[key]?
    | fail s!"missing Header field '{key}'"
  match Temporal.Payloads.stringAt #[payload] 0 "trace context" with
  | Except.ok value => pure value
  | .error error => fail s!"invalid Header field '{key}': {repr error}"

private def testRoundTripAndMerge : IO Unit := do
  let base : Header := {
    fields := (Std.HashMap.emptyWithCapacity 1).insert
      "tenant" (Temporal.Payloads.stringPayload "acme")
  }
  let injected ← getOk "context injection failed" <|
    tracePropagator.inject "trace-7" (some base)
  expect ((← payloadText injected "tenant") == "acme")
    "context injection discarded an unrelated caller Header"
  expect ((← payloadText injected "trace-id") == "trace-7")
    "context injection changed the propagated value"
  let extracted ← getOk "context extraction failed" <|
    tracePropagator.extract (some injected)
  expect (extracted == "trace-7")
    "context propagation did not round-trip"

private def testCollisionPolicies : IO Unit := do
  let base : Header := {
    fields := (Std.HashMap.emptyWithCapacity 1).insert
      "trace-id" (Temporal.Payloads.stringPayload "caller")
  }
  match tracePropagator.inject "propagated" (some base) with
  | .error (.collision "trace-id") => pure ()
  | _ => fail "default collision policy did not reject"
  let preserved ← getOk "preserve collision failed" <|
    tracePropagator.inject "propagated" (some base) .preserve
  expect ((← payloadText preserved "trace-id") == "caller")
    "preserve collision policy replaced the caller field"
  let overwritten ← getOk "overwrite collision failed" <|
    tracePropagator.inject "propagated" (some base) .overwrite
  expect ((← payloadText overwritten "trace-id") == "propagated")
    "overwrite collision policy retained the caller field"

private def testValidationAndDecodeFailure : IO Unit := do
  let invalidPropagator : Propagator Unit := {
    encode := fun _ => pure <|
      (Std.HashMap.emptyWithCapacity 1).insert "" {}
    decode := fun _ => pure ()
  }
  match invalidPropagator.inject () with
  | .error (.unsafeKey "") => pure ()
  | _ => fail "unsafe propagation key was accepted"
  match tracePropagator.extract none with
  | .error (.decode "trace-id is absent") => pure ()
  | _ => fail "missing propagated context was not classified"

def run : IO Unit := do
  testRoundTripAndMerge
  testCollisionPolicies
  testValidationAndDecodeFailure
  IO.println "Temporal context propagation tests passed"

end Temporal.Test.ContextPropagation

def main : IO Unit :=
  Temporal.Test.ContextPropagation.run
