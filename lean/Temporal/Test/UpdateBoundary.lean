import Temporal.Workflow.UpdateBoundary

namespace Temporal.Test.UpdateBoundary

open Temporal.Workflow
open Temporal.Workflow.UpdateBoundary

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def getWireOk {ε : Type}
    (detail : String) : Except ε α → IO α
  | .ok value => pure value
  | .error _ => fail detail

private def expectError
    (actual : Except Error α) (expected : Error) (detail : String) : IO Unit :=
  match actual with
  | .error error =>
      unless error == expected do
        fail s!"{detail}: expected {repr expected}, got {repr error}"
  | .ok _ => fail s!"{detail}: invalid Update boundary input was accepted"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def payloads (value : UInt8) : Activation.Payloads := {
  payloads := #[{ data := bytes #[value] }]
}

private def request
    (updateId : String) (name : String := "set-status")
    (argument : UInt8 := 0x31) : UpdateRequest := {
  «meta» := some {
    update_id := updateId
    identity := "client-1"
  }
  input := some {
    name
    args := some (payloads argument)
  }
  request_id := s!"{updateId}-request"
}

private def requestMessage
    (messageId updateId : String) (sequencingEventId : Int64)
    (name : String := "set-status") (argument : UInt8 := 0x31) :
    IO ProtocolMessage := do
  let encoded ← getWireOk "canonical Update request did not encode" <|
    _root_.temporal.api.update.v1.Request.encode
      (request updateId name argument)
  pure {
    id := messageId
    protocol_instance_id := updateId
    sequencing_id := some (.event_id sequencingEventId)
    body := some {
      type_url := requestTypeUrl
      value := encoded
    }
  }

private def taskWith
    (messages : Array ProtocolMessage) (startedEventId : Int64 := 20) :
    PollResponse := {
  started_event_id := startedEventId
  messages
}

private def updateAt
    (delivery : Delivery) (index : Nat) : IO Activation.WorkflowUpdate := do
  let some update := delivery.updates[index]?
    | fail s!"Update {index} was missing"
  let some job := delivery.jobs[index]?
    | fail s!"Update job {index} was missing"
  expect (job.sourceEventId == some update.sequencingEventId)
    s!"Update job {index} lost its sequencing Event ID"
  match job.variant with
  | .updateWorkflow jobUpdate =>
      expect (jobUpdate.requestMessageId == update.requestMessageId &&
          jobUpdate.protocolInstanceId == update.protocolInstanceId)
        s!"Update job {index} did not retain its decoded request"
  | _ => fail s!"job {index} was not a Workflow Update"
  pure update

private def firstPayloadData
    (value : Option Activation.Payloads) : Option ByteArray :=
  value.bind fun payloads => payloads.payloads[0]?.map (·.data)

private def testCanonicalExtractionAndOrdering : IO Unit := do
  let later ← requestMessage "request-b" "update-b" 8 "second" 0x42
  let earlier ← requestMessage "request-a" "update-a" 3 "first" 0x41
  let delivery ← getOk "canonical Update extraction failed" <|
    extract (taskWith #[later, earlier])
  expect (delivery.updates.size == 2 && delivery.jobs.size == 2)
    "Update extraction changed the number of activation jobs"
  let first ← updateAt delivery 0
  let second ← updateAt delivery 1
  expect (first.requestMessageId == "request-a" &&
      first.protocolInstanceId == "update-a" &&
      first.sequencingEventId.toInt64 == 3 &&
      !first.replayAccepted)
    "Update messages were not sorted by sequencing Event ID"
  expect (second.requestMessageId == "request-b" &&
      second.protocolInstanceId == "update-b" &&
      second.sequencingEventId.toInt64 == 8)
    "later Update message was not retained"
  expect (first.request.«meta».map (·.update_id) == some "update-a" &&
      first.request.input.map (·.name) == some "first" &&
      firstPayloadData (first.request.input.bind (·.args)) ==
        some (bytes #[0x41]))
    "canonical Request Any changed while entering the activation"

private def testMalformedAndDuplicateExtraction : IO Unit := do
  let base ← requestMessage "request-1" "update-1" 4
  let wrongCorrelation ← requestMessage "request-2" "request-update" 5
  let wrongCorrelation := {
    wrongCorrelation with
    protocol_instance_id := "envelope-update"
  }
  expectError
    (extract (taskWith #[wrongCorrelation]))
    (.protocolInstanceMismatch "request-2" "envelope-update" "request-update")
    "protocol instance and Request meta correlation mismatch"

  let duplicateMessage ← requestMessage "request-1" "update-2" 5
  expectError
    (extract (taskWith #[base, duplicateMessage]))
    (.duplicateMessageId "request-1")
    "duplicate protocol message ID"

  let duplicateInstance ← requestMessage "request-2" "update-1" 5
  expectError
    (extract (taskWith #[base, duplicateInstance]))
    (.duplicateProtocolInstanceId "update-1")
    "duplicate Update protocol instance ID"

  let malformedType := {
    base with
    body := base.body.map fun body => {
      body with
      type_url := "type.googleapis.com/temporal.api.update.v1.Acceptance"
    }
  }
  expectError
    (extract (taskWith #[malformedType]))
    (.unsupportedBodyType "request-1"
      "type.googleapis.com/temporal.api.update.v1.Acceptance")
    "non-Request Any type URL"

  let afterStart ← requestMessage "request-after" "update-after" 21
  expectError
    (extract (taskWith #[afterStart] 20))
    (.sequencingAfterWorkflowTaskStart "request-after" 21 20)
    "Update sequenced after the Workflow Task started event"

private def singleDelivery : IO Delivery := do
  let envelope ← requestMessage "request-1" "update-1" 7
  getOk "single Update extraction failed" <| extract (taskWith #[envelope])

private def onlyEffect
    (encoded : Encoded) (index : Nat) : IO Command.ProtocolEffect := do
  let some effect := encoded.effects[index]?
    | fail s!"protocol effect {index} was missing"
  pure effect

private def effectBody
    (effect : Command.ProtocolEffect) (expectedTypeUrl : String) :
    IO AnyMessage := do
  let some body := effect.envelope.body
    | fail s!"protocol message {effect.envelope.id} had no Any body"
  expect (body.type_url == expectedTypeUrl)
    s!"protocol message {effect.envelope.id} used the wrong Any type URL"
  pure body

private def testRejectionIsMessageOnly : IO Unit := do
  let delivery ← singleDelivery
  let update ← updateAt delivery 0
  let failure : Activation.Failure := {
    «message» := "not allowed"
    source := "lean-sdk"
    failure_info := some (.application_failure_info {
      «type» := "UpdateRejected"
      non_retryable := true
    })
  }
  let encoded ← getOk "Update rejection encoding failed" <|
    encodeCompletion delivery #[{ update, response := .reject failure }]
  expect (encoded.effects.size == 1)
    "Update rejection produced more than one protocol message"
  let effect ← onlyEffect encoded 0
  expect (effect.envelope.id == "request-1/reject" &&
      effect.envelope.protocol_instance_id == "update-1" &&
      effect.intent.isNone)
    "Update rejection incorrectly produced a durable protocol command"
  let body ← effectBody effect rejectionTypeUrl
  let rejection ← getWireOk "Update Rejection Any did not decode" <|
    _root_.temporal.api.update.v1.Rejection.decode body.value
  expect (rejection.rejected_request_message_id == "request-1" &&
      rejection.rejected_request_sequencing_event_id == 7 &&
      rejection.failure.map (·.«message») == some "not allowed")
    "Update rejection lost correlation or failure fields"
  expect ((rejection.rejected_request.bind (·.«meta»)).map (·.update_id) ==
      some "update-1")
    "Update rejection did not echo the canonical request"

private def assertProtocolCommand
    (effect : Command.ProtocolEffect) (expected : Command.ProtocolEvent) :
    IO Unit := do
  let some intent := effect.intent
    | fail s!"protocol message {effect.envelope.id} had no command"
  expect (intent.attributes.message_id == effect.envelope.id &&
      intent.expectedEvent == expected)
    s!"protocol command for {effect.envelope.id} lost lifecycle correlation"
  let command ← match Command.toProto (.protocolMessage intent) with
    | .ok command => pure command
    | .error error =>
        fail s!"protocol command for {effect.envelope.id} failed: {repr error}"
  expect (command.command_type == Temporal.Proto.commandProtocolMessage)
    s!"protocol command for {effect.envelope.id} used the wrong command type"
  match command.attributes with
  | some (.protocol_message_command_attributes attributes) =>
      expect (attributes.message_id == effect.envelope.id)
        s!"protocol command for {effect.envelope.id} changed its message ID"
  | _ => fail s!"protocol command for {effect.envelope.id} used wrong attributes"

private def testAcceptanceAndCompletionAreCommandBacked : IO Unit := do
  let delivery ← singleDelivery
  let update ← updateAt delivery 0
  let encoded ← getOk "accepted Update completion encoding failed" <|
    encodeCompletion delivery #[
      { update, response := .accept },
      { update, response := .completeSuccess (payloads 0x52) }
    ]
  expect (encoded.effects.size == 2)
    "accepted Update did not produce acceptance and completion effects"
  let acceptanceEffect ← onlyEffect encoded 0
  let completionEffect ← onlyEffect encoded 1
  expect (acceptanceEffect.envelope.id == "request-1/accept" &&
      completionEffect.envelope.id == "request-1/complete")
    "accepted Update protocol message IDs changed"
  assertProtocolCommand acceptanceEffect
    (.updateAccepted "update-1" "request-1" 7)
  assertProtocolCommand completionEffect (.updateCompleted "update-1")

  let acceptanceBody ← effectBody acceptanceEffect acceptanceTypeUrl
  let acceptance ← getWireOk "Update Acceptance Any did not decode" <|
    _root_.temporal.api.update.v1.Acceptance.decode acceptanceBody.value
  expect (acceptance.accepted_request_message_id == "request-1" &&
      acceptance.accepted_request_sequencing_event_id == 7 &&
      (acceptance.accepted_request.bind (·.«meta»)).map (·.update_id) ==
        some "update-1")
    "Update acceptance did not echo the canonical request correlation"

  let responseBody ← effectBody completionEffect responseTypeUrl
  let response ← getWireOk "Update Response Any did not decode" <|
    _root_.temporal.api.update.v1.Response.decode responseBody.value
  expect (response.«meta».map (·.update_id) == some "update-1")
    "Update completion lost its Update ID"
  let some outcome := response.outcome
    | fail "Update completion omitted its Outcome"
  match outcome.value with
  | some (.success result) =>
      expect (firstPayloadData (some result) == some (bytes #[0x52]))
        "Update completion changed its successful result"
  | _ => fail "successful Update completion used the wrong Outcome variant"

private def testRetainedAcceptanceAndLaterCompletion : IO Unit := do
  let delivery ← singleDelivery
  let update ← updateAt delivery 0
  let (accepted, acceptance) ← getOk
    "retained Update acceptance failed" <|
    advance State.empty delivery #[{ update, response := .accept }]
  expect (accepted.size == 1 && accepted.openCount == 1 &&
      accepted.lifecycle? "update-1" == some .accepted)
    "retained Update acceptance did not leave one open lifecycle"
  let some retained := accepted.update? "update-1"
    | fail "retained Update acceptance lost its canonical request"
  expect (retained.requestMessageId == "request-1" &&
      retained.sequencingEventId.toInt64 == 7 &&
      retained.request.request_id == "update-1-request" &&
      retained.request.input.map (·.name) == some "set-status")
    "retained Update acceptance changed its canonical request"
  expect (acceptance.effects.size == 1)
    "accept-only activation emitted an unexpected number of effects"
  let acceptanceEffect ← onlyEffect acceptance 0
  assertProtocolCommand acceptanceEffect
    (.updateAccepted "update-1" "request-1" 7)
  let acceptanceBody ← effectBody acceptanceEffect acceptanceTypeUrl
  let acceptanceMessage ← getWireOk
    "retained Update Acceptance Any did not decode" <|
    _root_.temporal.api.update.v1.Acceptance.decode acceptanceBody.value
  expect ((acceptanceMessage.accepted_request.bind (·.«meta»)).map
      (·.update_id) == some "update-1")
    "retained acceptance did not echo the canonical Update request"

  let (idle, idleEncoded) ← getOk
    "accepted Update could not remain idle" <|
    advance accepted ({} : Delivery) #[]
  expect (idle.openCount == 1 && idleEncoded.effects.isEmpty)
    "an unrelated activation changed an accepted Update lifecycle"

  let (completed, completion) ← getOk
    "later Update completion failed" <|
    advance idle ({} : Delivery) #[{
      update
      response := .completeSuccess (payloads 0x62)
    }]
  expect (completed.size == 1 && completed.openCount == 0 &&
      completed.lifecycle? "update-1" == some .completed)
    "later Update completion did not retain its terminal tombstone"
  expect (completion.effects.size == 1)
    "later Update completion emitted an unexpected number of effects"
  let completionEffect ← onlyEffect completion 0
  assertProtocolCommand completionEffect (.updateCompleted "update-1")
  let responseBody ← effectBody completionEffect responseTypeUrl
  let response ← getWireOk "later Update Response Any did not decode" <|
    _root_.temporal.api.update.v1.Response.decode responseBody.value
  expect (response.«meta».map (·.update_id) == some "update-1")
    "later Update completion lost its retained Update ID"
  match response.outcome.bind (·.value) with
  | some (.success result) =>
      expect (firstPayloadData (some result) == some (bytes #[0x62]))
        "later Update completion changed its successful result"
  | _ => fail "later Update completion used the wrong Outcome variant"

private def testRetainedFailureCompletion : IO Unit := do
  let delivery ← singleDelivery
  let update ← updateAt delivery 0
  let (accepted, _) ← getOk "failure-path Update acceptance failed" <|
    advance State.empty delivery #[{ update, response := .accept }]
  let failure : Activation.Failure := {
    «message» := "Update handler failed"
    source := "lean-sdk"
  }
  let (completed, encoded) ← getOk
    "later failed Update completion failed" <|
    advance accepted ({} : Delivery) #[{
      update
      response := .completeFailure failure
    }]
  expect (completed.lifecycle? "update-1" == some .completed &&
      completed.openCount == 0)
    "failed Update completion did not close its retained lifecycle"
  let effect ← onlyEffect encoded 0
  let body ← effectBody effect responseTypeUrl
  let response ← getWireOk "failed Update Response Any did not decode" <|
    _root_.temporal.api.update.v1.Response.decode body.value
  match response.outcome.bind (·.value) with
  | some (.failure encodedFailure) =>
      expect (encodedFailure.«message» == "Update handler failed" &&
          encodedFailure.source == "lean-sdk")
        "later failed Update completion changed its canonical Failure"
  | _ => fail "later failed Update completion used the wrong Outcome variant"

private def acceptedEvent
    (eventId sequencingEventId : Int64)
    (messageId updateId : String) : Event := {
  event_id := eventId
  event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
  attributes := some (.workflow_execution_update_accepted_event_attributes {
    protocol_instance_id := updateId
    accepted_request_message_id := messageId
    accepted_request_sequencing_event_id := sequencingEventId
    accepted_request := some (request updateId)
  })
}

private def admittedEvent
    (eventId : Int64) (updateId : String) : Event := {
  event_id := eventId
  event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED
  attributes := some (.workflow_execution_update_admitted_event_attributes {
    request := some (request updateId "durable-update" 0x71)
  })
}

private def testDurableAdmissionExtraction : IO Unit := do
  let delivery ← getOk "durable Update admission extraction failed" <|
    extract (taskWith #[] 20) #[admittedEvent 9 "update-durable"]
  expect (delivery.updates.size == 1 && delivery.jobs.size == 1)
    "durable Update admission did not produce exactly one activation job"
  let update ← updateAt delivery 0
  expect (update.requestMessageId == "update-durable/request" &&
      update.protocolInstanceId == "update-durable" &&
      update.sequencingEventId.toInt64 == 9 &&
      !update.replayAccepted &&
      update.request.input.map (·.name) == some "durable-update" &&
      firstPayloadData (update.request.input.bind (·.args)) ==
        some (bytes #[0x71]))
    "durable Update admission changed its synthesized correlation or Request"

  let missingRequest : Event := {
    event_id := 10
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED
    attributes := some
      (.workflow_execution_update_admitted_event_attributes {})
  }
  expectError
    (extract (taskWith #[] 20) #[missingRequest])
    (.malformedAdmittedEvent 10)
    "durable Update admission without a Request"
  expectError
    (fromFollowingEvents #[] #[missingRequest])
    (.malformedAdmittedEvent 10)
    "replayed durable Update admission without a Request"

  let envelope ← requestMessage "live-request" "update-durable" 8
  expectError
    (extract (taskWith #[envelope] 20) #[
      admittedEvent 9 "update-durable"
    ])
    (.duplicateProtocolInstanceId "update-durable")
    "live and durable delivery of the same Update"

private def testReplayReconstruction : IO Unit := do
  let delivery ← getOk "accepted Update replay reconstruction failed" <|
    fromFollowingEvents #[
      { event_id := 30, event_type := .EVENT_TYPE_TIMER_FIRED },
      acceptedEvent 31 7 "request-1" "update-1"
    ]
  expect (delivery.updates.size == 1 && delivery.jobs.size == 1)
    "accepted Update event did not reconstruct exactly one activation job"
  let update ← updateAt delivery 0
  expect (update.replayAccepted &&
      update.requestMessageId == "request-1" &&
      update.protocolInstanceId == "update-1" &&
      update.sequencingEventId.toInt64 == 7 &&
      update.request.input.map (·.name) == some "set-status")
    "accepted Update replay reconstruction changed the original request"
  expectError
    (encodeCompletion delivery #[{
      update
      response := .reject { «message» := "replay divergence" }
    }])
    (.replayRejection "update-1")
    "replay reconstructed Update was allowed to reject"
  expectError
    (encodeCompletion delivery #[])
    (.replayLifecycleMismatch "update-1")
    "replay reconstructed Update was allowed to omit its recorded lifecycle"
  expectError
    (encodeCompletion delivery #[{ update, response := .accept }])
    (.replayLifecycleMismatch "update-1")
    "replay reconstructed Update was allowed to omit its recorded completion"

  let (accepted, acceptance) ← getOk
    "replay reconstructed Update could not remain accepted" <|
    advance State.empty delivery #[{ update, response := .accept }]
  expect (accepted.lifecycle? "update-1" == some .accepted &&
      accepted.openCount == 1 && acceptance.effects.size == 1)
    "replay reconstructed accept-only lifecycle was not retained"
  let (completed, completion) ← getOk
    "replay reconstructed Update could not complete later" <|
    advance accepted ({} : Delivery) #[{
      update
      response := .completeSuccess (payloads 0x72)
    }]
  expect (completed.lifecycle? "update-1" == some .completed &&
      completed.openCount == 0 && completion.effects.size == 1)
    "replay reconstructed Update did not retain its later completion"

private def testReplayEqualSequencingPreservesHistoryOrder : IO Unit := do
  let delivery ← getOk "equal-sequencing Update replay reconstruction failed" <|
    fromFollowingEvents #[
      acceptedEvent 31 7 "request-b" "update-b",
      acceptedEvent 32 7 "request-a" "update-a"
    ]
  expect (delivery.updates.size == 2 && delivery.jobs.size == 2)
    "equal-sequencing accepted Updates changed the delivery size"
  let first ← updateAt delivery 0
  let second ← updateAt delivery 1
  expect (first.requestMessageId == "request-b" &&
      first.protocolInstanceId == "update-b" &&
      first.sequencingEventId.toInt64 == 7 &&
      second.requestMessageId == "request-a" &&
      second.protocolInstanceId == "update-a" &&
      second.sequencingEventId.toInt64 == 7)
    "equal-sequencing accepted Updates did not preserve History order"

private def testCompletionCorrelationAndLifecycle : IO Unit := do
  let delivery ← singleDelivery
  let update ← updateAt delivery 0
  let changed := { update with requestMessageId := "other-request" }
  expectError
    (encodeCompletion delivery #[{ update := changed, response := .accept }])
    (.resultCorrelationMismatch "update-1")
    "completion result with changed request correlation"
  expectError
    (encodeCompletion delivery #[{
      update
      response := .completeSuccess (payloads 0x61)
    }])
    (.responseBeforeAcceptance "update-1")
    "Update completion before acceptance"
  expectError
    (encodeCompletion delivery #[
      { update, response := .accept },
      { update, response := .accept }
    ])
    (.duplicateResponse "update-1")
    "duplicate Update lifecycle response"
  expectError
    (encodeCompletion delivery #[])
    (.missingAdmissionResponse "update-1")
    "Update request without acceptance or rejection"
  expectError
    (encodeCompletion delivery #[{ update, response := .accept }])
    (.acceptedWithoutCompletion "update-1")
    "Update acceptance without synchronous completion"

private def testRetainedLifecycleValidation : IO Unit := do
  let delivery ← singleDelivery
  let update ← updateAt delivery 0
  expectError
    (advance State.empty delivery #[{
      update
      response := .completeSuccess (payloads 0x61)
    }])
    (.responseBeforeAcceptance "update-1")
    "retained Update completion before acceptance"
  expectError
    (advance State.empty delivery #[])
    (.missingAdmissionResponse "update-1")
    "retained Update delivery without an admission response"

  let (accepted, _) ← getOk "validation Update acceptance failed" <|
    advance State.empty delivery #[{ update, response := .accept }]
  expectError
    (advance accepted ({} : Delivery) #[{
      update
      response := .reject { «message» := "too late" }
    }])
    (.rejectionAfterAcceptance "update-1")
    "retained Update rejection after acceptance"
  expectError
    (advance accepted ({} : Delivery) #[{ update, response := .accept }])
    (.duplicateResponse "update-1")
    "retained Update duplicate acceptance"
  expectError
    (advance accepted delivery #[])
    (.duplicateProtocolInstanceId "update-1")
    "retained Update duplicate admission"

  let changedRequest := {
    update.request with
    request_id := "changed-request"
  }
  let changed := { update with request := changedRequest }
  expectError
    (advance accepted ({} : Delivery) #[{
      update := changed
      response := .completeSuccess (payloads 0x62)
    }])
    (.resultCorrelationMismatch "update-1")
    "later Update result with a changed canonical request"
  let unknown := {
    update with
    requestMessageId := "unknown-request"
    protocolInstanceId := "unknown-update"
  }
  expectError
    (advance accepted ({} : Delivery) #[{
      update := unknown
      response := .completeSuccess (payloads 0x63)
    }])
    (.unsolicitedResult "unknown-update")
    "later Update result for an unknown protocol instance"

  let (completed, _) ← getOk "validation Update completion failed" <|
    advance accepted ({} : Delivery) #[{
      update
      response := .completeSuccess (payloads 0x64)
    }]
  expectError
    (advance completed ({} : Delivery) #[{
      update
      response := .completeSuccess (payloads 0x65)
    }])
    (.duplicateResponse "update-1")
    "retained Update duplicate completion"
  expectError
    (advance completed delivery #[])
    (.duplicateProtocolInstanceId "update-1")
    "completed Update duplicate admission"

  let rejection : Activation.Failure := { «message» := "not admitted" }
  let (rejected, _) ← getOk "validation Update rejection failed" <|
    advance State.empty delivery #[{ update, response := .reject rejection }]
  expect (rejected.lifecycle? "update-1" == some .rejected &&
      rejected.size == 1)
    "rejected Update did not retain its terminal tombstone"
  expectError
    (advance rejected ({} : Delivery) #[{ update, response := .accept }])
    (.duplicateResponse "update-1")
    "rejected Update accepted after its terminal response"

def run : IO Unit := do
  testCanonicalExtractionAndOrdering
  testMalformedAndDuplicateExtraction
  testRejectionIsMessageOnly
  testAcceptanceAndCompletionAreCommandBacked
  testRetainedAcceptanceAndLaterCompletion
  testRetainedFailureCompletion
  testDurableAdmissionExtraction
  testReplayReconstruction
  testReplayEqualSequencingPreservesHistoryOrder
  testCompletionCorrelationAndLifecycle
  testRetainedLifecycleValidation
  IO.println "Temporal Workflow Update boundary tests passed"

end Temporal.Test.UpdateBoundary

def main : IO Unit :=
  Temporal.Test.UpdateBoundary.run
