import Temporal.Workflow.API

namespace Temporal.Test.WorkflowApplicationFailure

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def detailsCodec : Payloads.Codec String := {
  encode := fun value => { payloads := #[Payloads.stringPayload value] }
  decode := fun payloads => Payloads.stringAt payloads.payloads 0 "details"
}

private def testCanonicalApplicationFailure : IO Unit := do
  let cause ← match Temporal.Failure.application
      "database unavailable" "DatabaseError" with
    | .ok cause => pure cause
    | .error error => fail s!"could not construct cause: {repr error}"
  let specification : ApplicationFailure := {
    typeName := "InventoryError"
    «message» := "inventory reservation failed"
    nonRetryable := true
    cause := some cause
    nextRetryDelay := some { seconds := 7, nanos := 8 }
    category := .APPLICATION_ERROR_CATEGORY_BENIGN
  }
  let specification ← match specification.withDetails
      (Temporal.PayloadCodec.DataConverter.ofCodec detailsCodec) "sku-42" with
    | .ok specification => pure specification
    | .error error => fail s!"details encoding failed: {repr error}"
  let failureValue ← match specification.toFailure with
    | .ok failureValue => pure failureValue
    | .error error => fail s!"application failure validation failed: {repr error}"
  expect (failureValue.«message» == "inventory reservation failed" &&
      failureValue.source == "temporal-sdk-lean")
    "application failure lost its common generated fields"
  match failureValue.failure_info with
  | some (.application_failure_info info) =>
      expect (info.«type» == "InventoryError" && info.non_retryable &&
          info.category == .APPLICATION_ERROR_CATEGORY_BENIGN &&
          info.next_retry_delay.map (·.seconds) == some 7)
        "application failure lost retry provenance"
      let some details := info.details
        | fail "application failure omitted encoded details"
      match Payloads.stringAt details.payloads 0 "details" with
      | .ok detail => do
          expect (detail == "sku-42")
            "application failure details changed"
      | .error error =>
          fail s!"application failure details were invalid: {repr error}"
  | _ => fail "application failure omitted ApplicationFailureInfo"
  let some cause := failureValue.cause
    | fail "application failure omitted its recursive cause"
  expect (cause.«message» == "database unavailable")
    "application failure cause changed"
  match (Workflow.failApplication specification :
      Except ApplicationFailure.Error (Workflow Unit)) with
  | .ok _ => pure ()
  | .error error => fail s!"Workflow failure helper rejected valid input: {repr error}"

private def testValidationAndCodecErrors : IO Unit := do
  match ({ typeName := "" } : ApplicationFailure).toFailure with
  | .error (.invalidFailure (.missingIdentity .applicationType)) => pure ()
  | .error error => fail s!"empty type returned the wrong error: {repr error}"
  | .ok _ => fail "empty application failure type was accepted"

  match ({
      typeName := "RetryLater"
      nextRetryDelay := some { seconds := 1, nanos := 1_000_000_000 }
    } : ApplicationFailure).toFailure with
  | .error (.invalidNextRetryDelay 1 1_000_000_000) => pure ()
  | .error error => fail s!"invalid retry delay returned the wrong error: {repr error}"
  | .ok _ => fail "noncanonical next retry delay was accepted"

  match ({
      typeName := "RetryLater"
      nextRetryDelay := some { seconds := 315_576_000_001 }
    } : ApplicationFailure).toFailure with
  | .error (.invalidNextRetryDelay 315_576_000_001 0) => pure ()
  | .error error => fail s!"oversized retry delay returned the wrong error: {repr error}"
  | .ok _ => fail "oversized protobuf retry delay was accepted"

  let invalidCause : Temporal.Failure.View := {
    «message» := "nested retry delay is invalid"
    info := .application {
      typeName := "NestedRetryLater"
      nonRetryable := false
      details := none
      nextRetryDelay := some { seconds := -1 }
      category := .APPLICATION_ERROR_CATEGORY_UNSPECIFIED
    }
  }
  match ({
      typeName := "InventoryError"
      cause := some invalidCause
    } : ApplicationFailure).toFailure with
  | .error (.invalidNextRetryDelay (-1) 0) => pure ()
  | .error error =>
      fail s!"invalid nested retry delay returned the wrong error: {repr error}"
  | .ok _ => fail "invalid nested retry delay was accepted"

  match ({
      typeName := "InventoryError"
      cause := some invalidCause
      limits := { maxDepth := 1, maxAggregateBytes := 10_000 }
    } : ApplicationFailure).toFailure with
  | .error (.invalidFailure (.recursionDepthExceeded 1 2)) => pure ()
  | .error error =>
      fail s!"cause-depth validation returned the wrong error: {repr error}"
  | .ok _ => fail "retry-delay traversal preceded the configured cause-depth bound"

  let stage : Temporal.PayloadCodec.Stage := {
    name := "broken-details"
    encode := fun _ => throw "encode failed"
    decode := pure
  }
  let chain ← match Temporal.PayloadCodec.Chain.create #[stage] with
    | .ok chain => pure chain
    | .error error => fail s!"test codec chain was invalid: {repr error}"
  let converter := Temporal.PayloadCodec.DataConverter.withPayloadCodecs
    detailsCodec chain
  match ({ typeName := "InventoryError" } : ApplicationFailure).withDetails
      converter "sku-42" with
  | .error (.payloadCodec
      (.stageFailure .encode "broken-details" "encode failed")) => pure ()
  | .error error => fail s!"codec failure lost provenance: {repr error}"
  | .ok _ => fail "failing details codec was accepted"

def main : IO Unit := do
  testCanonicalApplicationFailure
  testValidationAndCodecErrors

end Temporal.Test.WorkflowApplicationFailure

def main : IO Unit :=
  Temporal.Test.WorkflowApplicationFailure.main
