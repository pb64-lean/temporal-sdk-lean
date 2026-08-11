import Temporal.Worker.PollerScaling

namespace Temporal.Test.PollerScaling

open Temporal.Worker.PollerScaling

private def fail (detail : String) : IO α := throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def decision (delta : Int32) : Decision := {
  poll_request_delta_suggestion := delta
}

private def controller (minimum maximum : Nat) : IO Controller := do
  match ← Controller.create minimum maximum with
  | .ok controller => pure controller
  | .error error => fail s!"poller scaling controller creation failed: {repr error}"

private def apply (controller : Controller) (delta : Int32) : IO Change := do
  match ← controller.apply (decision delta) with
  | .ok change => pure change
  | .error error => fail s!"poller scaling decision failed: {repr error}"

private def scaleDownAfterEmpty
    (controller : Controller) (serverSupportsAutoscaling : Bool) : IO Change := do
  match ← controller.scaleDownAfterEmpty serverSupportsAutoscaling with
  | .ok change => pure change
  | .error error => fail s!"empty-poll scale-down failed: {repr error}"

private def testBoundsAndSignedSuggestions : IO Unit := do
  match ← Controller.create 0 4 with
  | .error (.invalidBounds 0 4) => pure ()
  | _ => fail "zero minimum poller count was accepted"
  match ← Controller.create 3 2 with
  | .error (.invalidBounds 3 2) => pure ()
  | _ => fail "inverted poller scaling bounds were accepted"
  match ← Controller.createWithInitial 1 4 5 with
  | .error (.invalidBounds 1 4) => pure ()
  | _ => fail "out-of-range initial poller count was accepted"

  let enrolled ← match ← Controller.createWithInitial 1 8 5 with
    | .ok controller => pure controller
    | .error error => fail s!"auto-enrolled controller failed: {repr error}"
  expect ((← enrolled.snapshot) == {
      minimum := 1, maximum := 8, desired := 5 })
    "auto-enrolled controller lost its initial poller count"

  let scaling ← controller 2 6
  let initial ← scaling.snapshot
  expect (initial.valid && initial == { minimum := 2, maximum := 6, desired := 2 })
    "poller scaling did not start at its minimum"
  expect ((← scaling.active 0) && (← scaling.active 1) && !(← scaling.active 2))
    "initial active poller indices changed"

  let raised ← apply scaling 3
  expect (raised == { previous := 2, desired := 5 })
    "positive multi-poller suggestion was not applied"
  let saturated ← apply scaling 100
  expect (saturated == { previous := 5, desired := 6 })
    "positive suggestion did not clamp at the maximum"
  let lowered ← apply scaling (-2)
  expect (lowered == { previous := 6, desired := 4 })
    "negative multi-poller suggestion was not applied"
  let floored ← apply scaling (-100)
  expect (floored == { previous := 4, desired := 2 })
    "negative suggestion did not clamp at the minimum"
  let unchanged ← apply scaling 0
  expect (unchanged == { previous := 2, desired := 2 } &&
      (← scaling.snapshot).valid)
    "zero suggestion changed a valid controller"

private def testEmptyPollScaleDownSafety : IO Unit := do
  let legacy ← match ← Controller.createWithInitial 1 8 5 with
    | .ok controller => pure controller
    | .error error => fail s!"legacy empty-poll controller failed: {repr error}"
  let beforeDecision ← scaleDownAfterEmpty legacy false
  expect (beforeDecision == { previous := 5, desired := 5 })
    "legacy server scaled down before proving a scale-up path"
  discard <| apply legacy 0
  let afterDecision ← scaleDownAfterEmpty legacy false
  expect (afterDecision == { previous := 5, desired := 4 })
    "server decision did not unlock safe empty-poll scale-down"

  let modern ← match ← Controller.createWithInitial 1 8 5 with
    | .ok controller => pure controller
    | .error error => fail s!"modern empty-poll controller failed: {repr error}"
  let capability ← scaleDownAfterEmpty modern true
  expect (capability == { previous := 5, desired := 4 })
    "poller autoscaling capability did not permit empty-poll scale-down"

def run : IO Unit := do
  testBoundsAndSignedSuggestions
  testEmptyPollScaleDownSafety
  IO.println "Temporal poller scaling controller tests passed"

end Temporal.Test.PollerScaling

def main : IO Unit := Temporal.Test.PollerScaling.run
