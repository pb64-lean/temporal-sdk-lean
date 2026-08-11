import Temporal.Worker.WorkflowTaskCompletion

namespace Temporal.Test.WorkflowTaskCompletion

open Temporal.Worker.WorkflowTaskCompletion

private abbrev Request :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest
private abbrev Command := _root_.temporal.api.command.v1.Command
private abbrev Response :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def expectWireEq [BEq α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do fail detail

private def encoded (request : Request) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode
        request
  with
  | .ok bytes => pure bytes
  | .error error => fail s!"completion encoding failed: {repr error}"

private def encodedSize (request : Request) : IO Nat :=
  return (← encoded request).size

private def encodedResponse (response : Response) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse.encode
        response
  with
  | .ok bytes => pure bytes
  | .error error => fail s!"completion response encoding failed: {repr error}"

private def sameWire (left right : Request) : IO Bool :=
  return (← encoded left) == (← encoded right)

private def marker (name : String) : Command := {
  command_type := Temporal.Proto.commandRecordMarker
  attributes := some (.record_marker_command_attributes {
    marker_name := name
  })
}

private def markerName (command : Command) : Option String :=
  match command.attributes with
  | some (.record_marker_command_attributes attributes) =>
      some attributes.marker_name
  | _ => none

private def commandProtoSize (command : Command) : IO Nat :=
  match _root_.temporal.api.command.v1.Command.encode command with
  | .ok bytes => pure bytes.size
  | .error error => fail s!"command encoding failed: {repr error}"

private def baseRequest (commands : Array Command) : Request := {
  task_token := ByteArray.mk #[1, 2, 3]
  commands
  identity := "worker-1"
  sticky_attributes := some {
    worker_task_queue := some { name := "sticky-1" }
    schedule_to_start_timeout := some { seconds := 5 }
  }
  return_new_workflow_task := true
  force_create_new_workflow_task := true
  binary_checksum := "checksum-1"
  query_results := ({} : Std.HashMap String
    _root_.temporal.api.query.v1.WorkflowQueryResult)
      |>.insert "query-1" { error_message := "answer" }
  «namespace» := "default"
  resource_id := "workflow-1"
  messages := #[{
    id := "message-1"
    protocol_instance_id := "update-1"
  }]
  sdk_metadata := some {
    sdk_name := "temporal-sdk-lean"
    sdk_version := "0.1.0"
  }
  metering_metadata := some {
    nonfirst_local_activity_execution_attempts := 2
  }
  capabilities := some {
    discard_speculative_workflow_task_with_events := true
  }
  worker_version_stamp := some {
    build_id := "build-1"
    use_versioning := true
  }
  deployment := some {
    series_name := "deployment-1"
    build_id := "build-1"
  }
  versioning_behavior := .VERSIONING_BEHAVIOR_PINNED
  deployment_options := some {
    deployment_name := "deployment-1"
    build_id := "build-1"
    worker_versioning_mode := .WORKER_VERSIONING_MODE_VERSIONED
  }
  worker_instance_key := "worker-instance-1"
  worker_control_task_queue := "control-1"
}

private def getPlan
    (supported : Bool) (maximumRequestBytes maximumBufferedCommandBytes : Nat)
    (request : Request) : IO (Array Request) :=
  match plan supported maximumRequestBytes maximumBufferedCommandBytes request with
  | .ok planned => pure planned.pages
  | .error error => fail s!"completion planning failed: {repr error}"

private def expectPlanError
    (expected : Error) (maximumRequestBytes maximumBufferedCommandBytes : Nat)
    (request : Request) (supported : Bool := true) : IO Unit :=
  match plan supported maximumRequestBytes maximumBufferedCommandBytes request with
  | .error actual => expectEq actual expected "completion planning error changed"
  | .ok _ => fail s!"completion plan unexpectedly succeeded: {repr expected}"

private def testDisabledAndAlreadySmall : IO Unit := do
  let request := baseRequest #[marker "one"]
  let exactSize ← encodedSize request
  let disabled ← getPlan false exactSize 0 request
  expectEq disabled.size 1 "disabled pagination changed the request count"
  expect (← sameWire disabled[0]! request)
    "disabled pagination changed the request"
  expectPlanError .paginationUnsupported (exactSize - 1) 0 request false
  let exact ← getPlan true exactSize 0 request
  expect (exact.size == 1 && (← sameWire exact[0]! request))
    "exact-boundary request was paginated"
  let prePaginated := { request with intermediate_page := true }
  expectPlanError .alreadyPaginated exactSize 0 prePaginated

private def assertIntermediateShape
    (original page : Request) (number : Nat) : IO Unit := do
  expect page.intermediate_page "intermediate page lost its marker"
  expectEq page.page_number (Int32.ofInt (Int.ofNat number))
    "intermediate page number changed"
  expect (page.task_token == original.task_token &&
      page.identity == original.identity &&
      page.«namespace» == original.«namespace» &&
      page.resource_id == original.resource_id &&
      page.worker_instance_key == original.worker_instance_key &&
      page.worker_control_task_queue == original.worker_control_task_queue)
    "intermediate page changed its routing envelope"
  let expected : Request := {
    task_token := original.task_token
    commands := page.commands
    identity := original.identity
    sticky_attributes := original.sticky_attributes
    «namespace» := original.«namespace»
    resource_id := original.resource_id
    worker_version_stamp := original.worker_version_stamp
    deployment := original.deployment
    versioning_behavior := original.versioning_behavior
    deployment_options := original.deployment_options
    worker_instance_key := original.worker_instance_key
    worker_control_task_queue := original.worker_control_task_queue
    page_number := Int32.ofInt (Int.ofNat number)
    intermediate_page := true
  }
  expect (← sameWire page expected)
    "intermediate page duplicated final-only completion fields"

private def testOrderedExactSizeSplit : IO Unit := do
  let commands := #[
    marker (String.ofList (List.replicate 120 'a')),
    marker (String.ofList (List.replicate 120 'b')),
    marker (String.ofList (List.replicate 120 'c')),
    marker (String.ofList (List.replicate 120 'd'))
  ]
  let request := baseRequest commands
  let oneIntermediate : Request := {
    task_token := request.task_token
    commands := #[commands[0]!]
    identity := request.identity
    sticky_attributes := request.sticky_attributes
    «namespace» := request.«namespace»
    resource_id := request.resource_id
    worker_version_stamp := request.worker_version_stamp
    deployment := request.deployment
    versioning_behavior := request.versioning_behavior
    deployment_options := request.deployment_options
    worker_instance_key := request.worker_instance_key
    intermediate_page := true
  }
  let oneFinal := { request with
    commands := #[commands[3]!]
    page_number := 3
  }
  let limit := max (← encodedSize oneIntermediate) (← encodedSize oneFinal)
  let pages ← getPlan true limit 0 request
  expectEq pages.size 4 "completion did not split into exact command pages"
  let mut observed : Array String := #[]
  for index in [0:pages.size] do
    let page := pages[index]!
    expect ((← encodedSize page) <= limit)
      "planned completion page exceeded the exact wire limit"
    for command in page.commands do
      let some name := markerName command
        | fail "planned completion changed a marker command"
      observed := observed.push name
    if index + 1 < pages.size then
      assertIntermediateShape request page index
    else
      expect (!page.intermediate_page &&
          page.page_number == Int32.ofInt (Int.ofNat index))
        "final page changed its pagination fields"
      let expected := { request with
        commands := page.commands
        page_number := Int32.ofInt (Int.ofNat index)
      }
      expect (← sameWire page expected)
        "final page lost completion fields"
  expectEq observed (commands.map (markerName · |>.getD ""))
    "completion pagination changed command order"

private def testFinalSuffixMinimizesBufferedCommands : IO Unit := do
  let commands := #[
    marker (String.ofList (List.replicate 160 'a')),
    marker (String.ofList (List.replicate 160 'b')),
    marker (String.ofList (List.replicate 160 'c'))
  ]
  let request := baseRequest commands
  let finalTwo := { request with
    commands := commands.extract 1 3
    page_number := 1
  }
  let oneIntermediate : Request := {
    task_token := request.task_token
    commands := #[commands[0]!]
    identity := request.identity
    sticky_attributes := request.sticky_attributes
    «namespace» := request.«namespace»
    resource_id := request.resource_id
    worker_version_stamp := request.worker_version_stamp
    deployment := request.deployment
    versioning_behavior := request.versioning_behavior
    deployment_options := request.deployment_options
    worker_instance_key := request.worker_instance_key
    intermediate_page := true
  }
  let maximumRequestBytes := max (← encodedSize finalTwo)
    (← encodedSize oneIntermediate)
  let maximumBufferedCommandBytes ← commandProtoSize commands[0]!
  let pages ← getPlan true maximumRequestBytes
    maximumBufferedCommandBytes request
  expectEq pages.size 2 "planner did not maximize the final command suffix"
  expectEq (pages[0]!.commands.map (markerName · |>.getD "")) #[
    markerName commands[0]! |>.getD ""
  ] "planner buffered more commands than necessary"
  expectEq (pages[1]!.commands.map (markerName · |>.getD "")) #[
    markerName commands[1]! |>.getD "",
    markerName commands[2]! |>.getD ""
  ] "planner changed the maximal final suffix"
  expect ((← encodedSize pages[0]!) > maximumBufferedCommandBytes)
    "buffer regression did not distinguish request framing from Command bytes"
  expectPlanError .bufferedCommandsTooLarge maximumRequestBytes
    (maximumBufferedCommandBytes - 1) request

private def testEmptyFinalCommandPage : IO Unit := do
  let command := marker (String.ofList (List.replicate 80 'x'))
  let request := { baseRequest #[command] with
    sdk_metadata := some {
      sdk_name := String.ofList (List.replicate 600 's')
      sdk_version := "0.1.0"
    }
  }
  let finalEmpty := { request with commands := #[], page_number := 1 }
  let limit ← encodedSize finalEmpty
  let pages ← getPlan true limit 0 request
  expectEq pages.size 2 "completion did not reserve an empty final page"
  expect (pages[0]!.intermediate_page && pages[0]!.commands.size == 1)
    "empty-final plan did not put the command on its intermediate page"
  let expectedFinal := { request with commands := #[], page_number := 1 }
  expect (!pages[1]!.intermediate_page && pages[1]!.commands.isEmpty &&
      (← sameWire pages[1]! expectedFinal))
    "empty final page lost final-only metadata"

private def testUnrepresentablePlans : IO Unit := do
  let hugeCommand := marker (String.ofList (List.replicate 1000 'z'))
  let small := baseRequest #[hugeCommand]
  let emptyFinal ← encodedSize { small with commands := #[], page_number := 1 }
  expectPlanError (.commandTooLarge 0) (emptyFinal + 8) 0 small

  let hugeEnvelope := { baseRequest #[] with
    sdk_metadata := some {
      sdk_name := String.ofList (List.replicate 1000 'm')
    }
  }
  expectPlanError .finalEnvelopeTooLarge 64 0 hugeEnvelope

private def testPageNumberTierReplansFinalSuffix : IO Unit := do
  let command := marker (String.ofList (List.replicate 1000 't'))
  let prototype := baseRequest #[command]
  let final127 := { prototype with page_number := 127 }
  let final128 := { prototype with page_number := 128 }
  let limit ← encodedSize final127
  expectEq (← encodedSize final128) (limit + 1)
    "128-page final did not cross the protobuf varint boundary"
  let twoIntermediate : Request := {
    task_token := prototype.task_token
    commands := #[command, command]
    identity := prototype.identity
    sticky_attributes := prototype.sticky_attributes
    «namespace» := prototype.«namespace»
    resource_id := prototype.resource_id
    worker_version_stamp := prototype.worker_version_stamp
    deployment := prototype.deployment
    versioning_behavior := prototype.versioning_behavior
    deployment_options := prototype.deployment_options
    worker_instance_key := prototype.worker_instance_key
    intermediate_page := true
  }
  expect ((← encodedSize twoIntermediate) > limit)
    "page-tier fixture allowed two commands on one intermediate page"
  let pages ← getPlan true limit 0
    (baseRequest (Array.replicate 129 command))
  expectEq pages.size 130
    "128-page varint growth did not replan the final command suffix"
  expectEq pages.back!.page_number 129
    "replanned final page number changed"
  expect pages.back!.commands.isEmpty
    "128-page varint growth retained an over-limit final command"

private def testPageLimit : IO Unit := do
  let command := marker (String.ofList (List.replicate 1000 'p'))
  let prototype := baseRequest #[command]
  let intermediate : Request := {
    task_token := prototype.task_token
    commands := #[command]
    identity := prototype.identity
    sticky_attributes := prototype.sticky_attributes
    «namespace» := prototype.«namespace»
    resource_id := prototype.resource_id
    worker_version_stamp := prototype.worker_version_stamp
    deployment := prototype.deployment
    versioning_behavior := prototype.versioning_behavior
    deployment_options := prototype.deployment_options
    worker_instance_key := prototype.worker_instance_key
    page_number := 1023
    intermediate_page := true
  }
  let final := { prototype with page_number := 1023 }
  let limit := max (← encodedSize intermediate) (← encodedSize final)
  let lowPages ← getPlan true limit 0
    (baseRequest (Array.replicate 128 command))
  expectEq lowPages.size 128 "127-page protobuf tier changed"
  expectEq lowPages.back!.page_number 127
    "127-page final number changed"
  let highPages ← getPlan true limit 0
    (baseRequest (Array.replicate 129 command))
  expectEq highPages.size 129 "128-page protobuf tier changed"
  expectEq highPages.back!.page_number 128
    "128-page final number changed"
  let maximum ← getPlan true limit 0
    (baseRequest (Array.replicate maximumPages command))
  expectEq maximum.size maximumPages
    "maximum completion page count was rejected"
  expectEq maximum.back!.page_number 1023
    "maximum completion final page number changed"
  let request := baseRequest (Array.replicate (maximumPages + 1) command)
  expectPlanError .tooManyPages limit 0 request

private def deliveryPlan : IO Plan := do
  let commands := #[
    marker (String.ofList (List.replicate 120 'a')),
    marker (String.ofList (List.replicate 120 'b')),
    marker (String.ofList (List.replicate 120 'c'))
  ]
  let request := baseRequest commands
  let oneIntermediate : Request := {
    task_token := request.task_token
    commands := #[commands[0]!]
    identity := request.identity
    sticky_attributes := request.sticky_attributes
    «namespace» := request.«namespace»
    resource_id := request.resource_id
    worker_version_stamp := request.worker_version_stamp
    deployment := request.deployment
    versioning_behavior := request.versioning_behavior
    deployment_options := request.deployment_options
    worker_instance_key := request.worker_instance_key
    page_number := 1
    intermediate_page := true
  }
  let oneFinal := { request with
    commands := #[commands[2]!]
    page_number := 2
  }
  let limit := max (← encodedSize oneIntermediate) (← encodedSize oneFinal)
  let planned ← match plan true limit 0 request with
    | .ok planned => pure planned
    | .error error => fail s!"delivery fixture planning failed: {repr error}"
  let pages := planned.pages
  expectEq pages.size 3 "delivery fixture did not produce three pages"
  pure planned

private def encodePages (pages : Array Request) : IO (Array ByteArray) := do
  let mut result := Array.emptyWithCapacity pages.size
  for page in pages do
    result := result.push (← encoded page)
  pure result

private def encodePageSequence
    (pages : Array Request) (indices : Array Nat) : IO (Array ByteArray) := do
  let mut result := Array.emptyWithCapacity indices.size
  for index in indices do
    let some page := pages[index]?
      | fail "delivery test requested a missing page"
    result := result.push (← encoded page)
  pure result

private def clientRpcError (code : Grpc.Code) : ClientError :=
  .transport (.rpc (Grpc.Status.error code "delivery test peer failure"))

private def canonicalBufferLostError : IO ClientError := do
  let detailPayload ← match
      _root_.temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure.encode
        {}
    with
    | .ok bytes => pure bytes
    | .error error => fail s!"buffer-lost detail encoding failed: {repr error}"
  let statusPayload ← match _root_.google.rpc.Status.encode {
      code := 10
      «message» := "buffer lost"
      details := #[{
        type_url :=
          Temporal.Worker.RpcDetails.workflowTaskCompletionBufferLostTypeUrl
        value := detailPayload
      }]
    }
    with
    | .ok bytes => pure bytes
    | .error error => fail s!"rich status encoding failed: {repr error}"
  pure (.transport (.rpc
    (Grpc.Status.error .aborted "completion buffer lost")
    (some statusPayload)))

private def expectRpcCode
    (result : Except DeliveryError Response) (expected : Grpc.Code)
    (detail : String) : IO Unit :=
  match result with
  | .error (.rpc (.transport (.rpc status _))) =>
      expectEq status.code expected detail
  | _ => fail detail

private def testOrderedDelivery : IO Unit := do
  let frozen ← deliveryPlan
  let pages := frozen.pages
  let expected ← encodePages pages
  let observed ← IO.mkRef (#[] : Array ByteArray)
  let backoffs ← IO.mkRef 0
  let finalResponse : Response := { reset_history_event_id := 73 }
  let result ← deliver frozen (fun _ => false)
    (do backoffs.modify (fun count => count + 1); pure (.ok ()))
    (fun request => do
      let requestBytes ← encoded request
      observed.modify (fun calls => calls.push requestBytes)
      if request.intermediate_page then
        pure (.ok {})
      else
        pure (.ok finalResponse))
  match result with
  | .ok response =>
      expectEq response.reset_history_event_id 73
        "delivery changed the final response"
  | .error _ => fail "ordered completion delivery failed"
  expectWireEq (← observed.get) expected
    "delivery changed the frozen page order or bytes"
  expectEq (← backoffs.get) 0
    "successful delivery unexpectedly backed off"

private def testOrdinarySamePageRetry : IO Unit := do
  let frozen ← deliveryPlan
  let pages := frozen.pages
  let observed ← IO.mkRef (#[] : Array ByteArray)
  let pageOneAttempts ← IO.mkRef 0
  let backoffs ← IO.mkRef 0
  let unavailable := clientRpcError .unavailable
  let plainAborted := clientRpcError .aborted
  let result ← deliver frozen (fun _ => true)
    (do backoffs.modify (fun count => count + 1); pure (.ok ()))
    (fun request => do
      let requestBytes ← encoded request
      observed.modify (fun calls => calls.push requestBytes)
      if request.page_number == 1 then
        let attempt ← pageOneAttempts.get
        pageOneAttempts.set (attempt + 1)
        if attempt == 0 then
          pure (.error unavailable)
        else if attempt == 1 then
          pure (.error plainAborted)
        else
          pure (.ok {})
      else
        pure (.ok {}))
    (samePageRetries := 2)
  match result with
  | .ok _ => pure ()
  | .error _ => fail "ordinary same-page retries did not recover"
  let expected ← encodePageSequence pages #[0, 1, 1, 1, 2]
  expectWireEq (← observed.get) expected
    "ordinary retry changed pages or restarted the plan"
  expectEq (← backoffs.get) 2
    "ordinary retry backoff count changed"

private def testBufferLossRestartAndBudget : IO Unit := do
  let frozen ← deliveryPlan
  let pages := frozen.pages
  let bufferLost ← canonicalBufferLostError
  let observed ← IO.mkRef (#[] : Array ByteArray)
  let lost ← IO.mkRef false
  let backoffs ← IO.mkRef 0
  let result ← deliver frozen (fun _ => false)
    (do backoffs.modify (fun count => count + 1); pure (.ok ()))
    (fun request => do
      let requestBytes ← encoded request
      observed.modify (fun calls => calls.push requestBytes)
      let alreadyLost ← lost.get
      if request.page_number == 1 && !alreadyLost then
        lost.set true
        pure (.error bufferLost)
      else
        pure (.ok {}))
    (samePageRetries := 5)
    (bufferLossRestarts := 1)
  match result with
  | .ok _ => pure ()
  | .error _ => fail "typed buffer loss did not restart and recover"
  let expected ← encodePageSequence pages #[0, 1, 0, 1, 2]
  expectWireEq (← observed.get) expected
    "typed buffer loss did not restart exact pages from page zero"
  expectEq (← backoffs.get) 1
    "typed buffer loss consumed an ordinary retry budget"

  let exhaustedObserved ← IO.mkRef (#[] : Array ByteArray)
  let exhaustedBackoffs ← IO.mkRef 0
  let exhausted ← deliver frozen (fun _ => true)
    (do exhaustedBackoffs.modify (fun count => count + 1); pure (.ok ()))
    (fun request => do
      let requestBytes ← encoded request
      exhaustedObserved.modify (fun calls => calls.push requestBytes)
      if request.page_number == 1 then
        pure (.error bufferLost)
      else
        pure (.ok {}))
    (samePageRetries := 5)
    (bufferLossRestarts := 0)
  match exhausted with
  | .error (.bufferLost (.transport callError)) =>
      expect
        (Temporal.Worker.RpcDetails.isWorkflowTaskCompletionBufferLost callError)
        "buffer restart exhaustion lost its canonical RPC error"
  | _ => fail "buffer restart exhaustion changed its error"
  let exhaustedExpected ← encodePageSequence pages #[0, 1]
  expectWireEq (← exhaustedObserved.get) exhaustedExpected
    "typed buffer loss fell through to the same-page retry path"
  expectEq (← exhaustedBackoffs.get) 0
    "zero buffer-restart budget unexpectedly backed off"

  let delayCalls ← IO.mkRef 0
  let delayed ← deliver frozen (fun _ => true) (pure (.error ()))
    (fun _ => do
      delayCalls.modify (fun count => count + 1)
      pure (.error bufferLost))
    (bufferLossRestarts := 1)
  match delayed with
  | .error (.bufferLostRetryDelay (.transport callError)) =>
      expect
        (Temporal.Worker.RpcDetails.isWorkflowTaskCompletionBufferLost callError)
        "buffer-loss delay failure lost its canonical RPC provenance"
  | _ => fail "buffer-loss delay failure changed its error"
  expectEq (← delayCalls.get) 1
    "failed buffer-loss restart delay sent another page"

private def testRetryAndActionFailures : IO Unit := do
  let frozen ← deliveryPlan
  let pages := frozen.pages
  let unavailable := clientRpcError .unavailable
  let firstPage ← encoded pages[0]!

  let exhaustedCalls ← IO.mkRef (#[] : Array ByteArray)
  let exhaustedBackoffs ← IO.mkRef 0
  let exhausted ← deliver frozen (fun _ => true)
    (do exhaustedBackoffs.modify (fun count => count + 1); pure (.ok ()))
    (fun request => do
      let requestBytes ← encoded request
      exhaustedCalls.modify (fun calls => calls.push requestBytes)
      pure (.error unavailable))
    (samePageRetries := 2)
  expectRpcCode exhausted .unavailable
    "ordinary retry exhaustion changed its exact RPC status"
  expectWireEq (← exhaustedCalls.get) #[firstPage, firstPage, firstPage]
    "ordinary retry exhaustion did not resend one exact page"
  expectEq (← exhaustedBackoffs.get) 2
    "ordinary retry exhaustion changed its backoff count"

  let delayCalls ← IO.mkRef 0
  let delayResult ← deliver frozen (fun _ => true)
    (pure (.error ()))
    (fun _ => do
      delayCalls.modify (fun count => count + 1)
      pure (.error unavailable))
  match delayResult with
  | .error .retryDelay => pure ()
  | _ => fail "failed retry delay changed its error"
  expectEq (← delayCalls.get) 1
    "failed retry delay sent another page"

  let raisedDelayCalls ← IO.mkRef 0
  let raisedDelay ← deliver frozen (fun _ => true)
    (throw (IO.userError "retry delay raised"))
    (fun _ => do
      raisedDelayCalls.modify (fun count => count + 1)
      pure (.error unavailable))
  match raisedDelay with
  | .error .retryDelay => pure ()
  | _ => fail "raised retry delay changed its bounded error"
  expectEq (← raisedDelayCalls.get) 1
    "raised retry delay sent another page"

  let actionCalls ← IO.mkRef 0
  let actionResult ← deliver frozen (fun _ => true) (pure (.ok ()))
    (fun _ => do
      actionCalls.modify (fun count => count + 1)
      throw (IO.userError "send action raised"))
  match actionResult with
  | .error .actionRaised => pure ()
  | _ => fail "raised send action changed its bounded error"
  expectEq (← actionCalls.get) 1
    "raised send action was retried"

private def testIntermediateResponseContainment : IO Unit := do
  let frozen ← deliveryPlan
  let pages := frozen.pages
  let anomalies : Array Response := #[
    { activity_tasks := #[{
        task_token := ByteArray.mk #[4, 5, 6]
      }] },
    { workflow_task := some {
        task_token := ByteArray.mk #[7, 8, 9]
      } },
    { reset_history_event_id := 101 }
  ]
  let expectedRequest ← encoded pages[0]!
  for anomaly in anomalies do
    let expectedResponse ← encodedResponse anomaly
    let observed ← IO.mkRef (#[] : Array ByteArray)
    let result ← deliver frozen (fun _ => true) (pure (.ok ()))
      (fun request => do
        let requestBytes ← encoded request
        observed.modify (fun calls => calls.push requestBytes)
        pure (.ok anomaly))
    match result with
    | .error (.intermediateResponse response) =>
        expectWireEq (← encodedResponse response) expectedResponse
          "intermediate response was not preserved exactly"
    | _ => fail "nonempty intermediate response was not contained"
    expectWireEq (← observed.get) #[expectedRequest]
      "delivery continued after an intermediate response anomaly"

def run : IO Unit := do
  testDisabledAndAlreadySmall
  testOrderedExactSizeSplit
  testFinalSuffixMinimizesBufferedCommands
  testEmptyFinalCommandPage
  testUnrepresentablePlans
  testPageNumberTierReplansFinalSuffix
  testPageLimit
  testOrderedDelivery
  testOrdinarySamePageRetry
  testBufferLossRestartAndBudget
  testRetryAndActionFailures
  testIntermediateResponseContainment
  IO.println "Temporal Workflow Task completion planning and delivery tests passed"

end Temporal.Test.WorkflowTaskCompletion

def main : IO Unit :=
  Temporal.Test.WorkflowTaskCompletion.run
