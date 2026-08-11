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

private def propagatedFields
    (fields : Fields) (detail : String) : IO Unit := do
  let header : Header := { fields }
  expect ((← payloadText header "trace-id") == "trace-automatic") detail

private def testWorkflowInterceptor : IO Unit := do
  let interceptor := tracePropagator.workflowInterceptor "trace-automatic"
  let seq := Temporal.Workflow.Activation.OperationSeq.ofNat 1
  let activity ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createActivity seq .TRY_CANCEL {}) with
    | .ok action => pure action
    | .error detail => fail s!"Activity propagation failed: {detail}"
  match activity with
  | .createActivity _ _ attributes _ =>
      let some header := attributes.header
        | fail "Activity propagation omitted Header"
      propagatedFields header.fields "Activity propagation changed context"
  | _ => fail "Activity propagation changed action family"

  let localActivity ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createLocalActivity seq {}) with
    | .ok action => pure action
    | .error detail => fail s!"Local Activity propagation failed: {detail}"
  match localActivity with
  | .createLocalActivity _ request _ =>
      propagatedFields request.headers
        "Local Activity propagation changed context"
  | _ => fail "Local Activity propagation changed action family"

  let child ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createChild seq {}) with
    | .ok action => pure action
    | .error detail => fail s!"Child propagation failed: {detail}"
  match child with
  | .createChild _ attributes _ _ =>
      let some header := attributes.header
        | fail "Child propagation omitted Header"
      propagatedFields header.fields "Child propagation changed context"
  | _ => fail "Child propagation changed action family"

  let external ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createExternalSignal seq {}) with
    | .ok action => pure action
    | .error detail => fail s!"external Signal propagation failed: {detail}"
  match external with
  | .createExternalSignal _ attributes _ =>
      let some header := attributes.header
        | fail "external Signal propagation omitted Header"
      propagatedFields header.fields "external Signal propagation changed context"
  | _ => fail "external Signal propagation changed action family"

  let continued ← match Temporal.Workflow.Interceptor.interceptTerminal
      #[interceptor] (.continueAsNewRequest {}) with
    | .ok intent => pure intent
    | .error detail => fail s!"Continue-As-New propagation failed: {detail}"
  match continued with
  | .continueAsNewRequest request =>
      propagatedFields request.headers
        "Continue-As-New propagation changed context"
  | _ => fail "Continue-As-New propagation changed terminal family"

  let rawContinued ← match Temporal.Workflow.Interceptor.interceptTerminal
      #[interceptor] (.continueAsNew {}) with
    | .ok intent => pure intent
    | .error detail => fail s!"raw Continue-As-New propagation failed: {detail}"
  match rawContinued with
  | .continueAsNew attributes =>
      let some header := attributes.header
        | fail "raw Continue-As-New propagation omitted Header"
      propagatedFields header.fields
        "raw Continue-As-New propagation changed context"
  | _ => fail "raw Continue-As-New propagation changed terminal family"

  let repeated ← match Temporal.Workflow.Interceptor.interceptOutbound
      #[interceptor] (.createActivity seq .TRY_CANCEL {}) with
    | .ok action => pure action
    | .error detail => fail s!"replayed Activity propagation failed: {detail}"
  match activity, repeated with
  | .createActivity _ _ left _, .createActivity _ _ right _ =>
      let some leftHeader := left.header
        | fail "initial replay-stability action omitted Header"
      let some rightHeader := right.header
        | fail "repeated replay-stability action omitted Header"
      expect ((← payloadText leftHeader "trace-id") ==
          (← payloadText rightHeader "trace-id") &&
          leftHeader.fields.size == rightHeader.fields.size)
        "identical replay input changed propagated Header"
  | _, _ => fail "replayed propagation changed action family"

  let colliding : Header := {
    fields := (Std.HashMap.emptyWithCapacity 1).insert
      "trace-id" (Temporal.Payloads.stringPayload "caller")
  }
  match Temporal.Workflow.Interceptor.interceptOutbound #[interceptor]
      (.createActivity seq .TRY_CANCEL { header := some colliding }) with
  | .error detail =>
      expect (detail.contains "collision" && detail.contains "trace-id")
        "propagation collision lost its key"
  | .ok _ => fail "default Workflow propagation collision was accepted"

def run : IO Unit := do
  testRoundTripAndMerge
  testCollisionPolicies
  testValidationAndDecodeFailure
  testWorkflowInterceptor
  IO.println "Temporal context propagation tests passed"

end Temporal.Test.ContextPropagation

def main : IO Unit :=
  Temporal.Test.ContextPropagation.run
