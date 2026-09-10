module

public import Temporal.Proto.WorkerWire
public import Temporal.Worker.Client
public import Temporal.Worker.RpcDetails

public section

/-!
# Workflow Task completion pagination

Large Workflow Task completions can be split into command-only intermediate
pages followed by one final page. Planning is completed before any RPC is
sent, so an invalid plan cannot leave a partially transmitted completion.
-/

namespace Temporal.Worker.WorkflowTaskCompletion

abbrev Request :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest
abbrev Command := _root_.temporal.api.command.v1.Command
abbrev Response :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse
abbrev ClientError := Temporal.WorkerClient.Error

/-- An immutable completion sequence preflighted for pagination and wire size. -/
structure Plan where
  private mk ::
  private requests : Array Request

namespace Plan

/-- Inspect the exact requests without granting authority to replace them. -/
def pages (plan : Plan) : Array Request :=
  plan.requests

end Plan

/-- A completion plan could not be represented safely within the peer limit. -/
inductive Error where
  | alreadyPaginated
  | paginationUnsupported
  | requestEncoding
  | commandEncoding (index : Nat)
  | finalEnvelopeTooLarge
  | intermediateEnvelopeTooLarge
  | commandTooLarge (index : Nat)
  | bufferedCommandsTooLarge
  | tooManyPages
  | encodedSizeMismatch
deriving BEq, DecidableEq, Repr

/-- The service accepts page numbers `0` through `1023`. -/
def maximumPages : Nat := 1024

private partial def varintSize (value : Nat) : Nat :=
  if value < 128 then 1 else 1 + varintSize (value >>> 7)

private def encodedRequestSize (request : Request) : Except Error Nat :=
  match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode
        request
  with
  | .ok bytes => .ok bytes.size
  | .error _ => .error .requestEncoding

private structure CommandSize where
  /-- Standalone message bytes charged to the service's page buffer. -/
  proto : Nat
  /-- Bytes contributed by this repeated field to a complete request. -/
  request : Nat

private def commandSize
    (index : Nat) (command : Command) : Except Error CommandSize :=
  match _root_.temporal.api.command.v1.Command.encode command with
  | .error _ => .error (.commandEncoding index)
  | .ok bytes =>
      -- Field 2 is one length-delimited record per repeated Command.
      .ok {
        proto := bytes.size
        request :=
          varintSize ((2 <<< 3) ||| 2) + varintSize bytes.size + bytes.size
      }

private def pageNumber (number : Nat) : Int32 :=
  Int32.ofInt (Int.ofNat number)

/--
Intermediate acknowledgements buffer only Commands. Keep the opaque routing
and worker identity fields needed to address the same task. Versioning and
deployment fields are also repeated because the service validates them before
it recognizes an intermediate page; state-changing completion fields remain
exclusive to the final page.
-/
private def intermediatePage
    (request : Request) (number : Nat) (commands : Array Command) : Request := {
  task_token := request.task_token
  commands
  identity := request.identity
  sticky_attributes := request.sticky_attributes
  «namespace» := request.«namespace»
  resource_id := request.resource_id
  worker_version_stamp := request.worker_version_stamp
  deployment := request.deployment
  versioning_behavior := request.versioning_behavior
  deployment_options := request.deployment_options
  worker_instance_key := request.worker_instance_key
  worker_control_task_queue := request.worker_control_task_queue
  page_number := pageNumber number
  intermediate_page := true
}

private def finalPage
    (request : Request) (number : Nat) (commands : Array Command) : Request := {
  request with
  commands
  page_number := pageNumber number
  intermediate_page := false
}

private def sumRequestFrom (sizes : Array CommandSize) (start : Nat) : Nat :=
  (sizes.extract start sizes.size).foldl (fun total size =>
    total + size.request) 0

private def sumBufferedBefore (sizes : Array CommandSize) (stop : Nat) : Nat :=
  (sizes.extract 0 stop).foldl (fun total size => total + size.proto) 0

private def verifiedPage
    (expectedSize limit : Nat) (page : Request) : Except Error Request := do
  let actualSize ← encodedRequestSize page
  unless actualSize == expectedSize do
    throw .encodedSizeMismatch
  unless actualSize <= limit do
    throw .encodedSizeMismatch
  pure page

private def finalSuffixStart
    (request : Request)
    (maximumRequestBytes : Nat)
    (commandSizes : Array CommandSize)
    (assumedFinalPageNumber : Nat) : Except Error Nat := do
  let finalWithoutCommands := finalPage request assumedFinalPageNumber #[]
  let finalBaseSize ← encodedRequestSize finalWithoutCommands
  if finalBaseSize > maximumRequestBytes then
    throw .finalEnvelopeTooLarge
  let mut start := commandSizes.size
  let mut plannedSize := finalBaseSize
  while start > 0 do
    let index := start - 1
    let some nextSize := commandSizes[index]?
      | throw .encodedSizeMismatch
    if plannedSize + nextSize.request <= maximumRequestBytes then
      plannedSize := plannedSize + nextSize.request
      start := index
    else
      break
  pure start

private partial def buildIntermediatePages
    (request : Request)
    (maximumRequestBytes : Nat)
    (commandSizes : Array CommandSize)
    (finalStart start number : Nat)
    (pages : Array Request) : Except Error (Array Request) := do
  if start == finalStart then
    return pages
  if number + 1 >= maximumPages then
    throw .tooManyPages
  let intermediateWithoutCommands := intermediatePage request number #[]
  let intermediateBaseSize ← encodedRequestSize intermediateWithoutCommands
  if intermediateBaseSize > maximumRequestBytes then
    throw .intermediateEnvelopeTooLarge
  let mut stop := start
  let mut plannedSize := intermediateBaseSize
  while stop < finalStart do
    let some nextSize := commandSizes[stop]?
      | throw .encodedSizeMismatch
    if plannedSize + nextSize.request <= maximumRequestBytes then
      plannedSize := plannedSize + nextSize.request
      stop := stop + 1
    else
      break
  if stop == start then
    throw (.commandTooLarge start)
  let commands := request.commands.extract start stop
  let page := intermediatePage request number commands
  let page ← verifiedPage plannedSize maximumRequestBytes page
  buildIntermediatePages request maximumRequestBytes commandSizes
    finalStart stop (number + 1) (pages.push page)

private structure TierPlan where
  intermediates : Array Request
  finalStart : Nat

private def planTier
    (request : Request)
    (maximumRequestBytes maximumBufferedCommandBytes : Nat)
    (commandSizes : Array CommandSize)
    (assumedFinalPageNumber : Nat) : Except Error TierPlan := do
  let finalStart ← finalSuffixStart request maximumRequestBytes commandSizes
    assumedFinalPageNumber
  if maximumBufferedCommandBytes > 0 &&
      sumBufferedBefore commandSizes finalStart > maximumBufferedCommandBytes then
    throw .bufferedCommandsTooLarge
  let intermediates ← buildIntermediatePages request maximumRequestBytes
    commandSizes finalStart 0 0 #[]
  pure { intermediates, finalStart }

private def finishPlan
    (request : Request)
    (maximumRequestBytes : Nat)
    (commandSizes : Array CommandSize)
    (tier : TierPlan) : Except Error (Array Request) := do
  let number := tier.intermediates.size
  if number == 0 || number >= maximumPages then
    throw .tooManyPages
  let commands := request.commands.extract tier.finalStart request.commands.size
  let page := finalPage request number commands
  let finalBaseSize ← encodedRequestSize (finalPage request number #[])
  let expectedSize := finalBaseSize + sumRequestFrom commandSizes tier.finalStart
  pure (tier.intermediates.push
    (← verifiedPage expectedSize maximumRequestBytes page))

/--
Plan the exact immutable request sequence for one Workflow Task completion.
Pagination is fail-closed and opt-in. `maximumRequestBytes` is the transport's
per-message ceiling. `maximumBufferedCommandBytes` is the service's cumulative
limit over standalone Command messages on intermediate pages; zero disables
that cumulative limit.
-/
def plan
    (paginationSupported : Bool)
    (maximumRequestBytes maximumBufferedCommandBytes : Nat)
    (request : Request) : Except Error Plan := do
  if request.intermediate_page || request.page_number != 0 then
    throw .alreadyPaginated
  let originalSize ← encodedRequestSize request
  if originalSize <= maximumRequestBytes then
    return .mk #[request]
  if !paginationSupported then
    throw .paginationUnsupported
  let mut commandSizes := Array.emptyWithCapacity request.commands.size
  for index in [0:request.commands.size] do
    let some command := request.commands[index]?
      | throw .encodedSizeMismatch
    commandSizes := commandSizes.push (← commandSize index command)
  -- Positive page numbers below 128 share one protobuf size. If that tier
  -- cannot hold the prefix, recompute for the two-byte 128..1023 tier.
  let low ← planTier request maximumRequestBytes
    maximumBufferedCommandBytes commandSizes 1
  let pages ← if low.intermediates.size < 128 then
    finishPlan request maximumRequestBytes commandSizes low
  else
    let high ← planTier request maximumRequestBytes
      maximumBufferedCommandBytes commandSizes 128
    finishPlan request maximumRequestBytes commandSizes high
  pure (.mk pages)

/-- Delivery failed before the final completion acknowledgement was accepted. -/
inductive DeliveryError where
  | invalidPlan
  | rpc (error : ClientError)
  | retryDelay
  | actionRaised
  /-- The peer cleared all buffered pages and left the original token valid. -/
  | bufferLost (error : ClientError)
  /-- Buffer loss was canonical, but the restart delay could not complete. -/
  | bufferLostRetryDelay (error : ClientError)
  /-- A nonterminal page unexpectedly transferred task-token custody. -/
  | intermediateResponse (response : Response)

namespace DeliveryError

/-- Bounded diagnostics which do not render peer details or transferred tokens. -/
def render : DeliveryError → String
  | .invalidPlan => "invalid Workflow Task completion page plan"
  | .rpc _ => "Workflow Task completion page RPC failed"
  | .retryDelay => "Workflow Task completion page retry delay failed"
  | .actionRaised => "Workflow Task completion page RPC raised unexpectedly"
  | .bufferLost _ =>
      "Workflow Task completion buffer-loss restart budget was exhausted"
  | .bufferLostRetryDelay _ =>
      "Workflow Task completion buffer-loss restart delay failed"
  | .intermediateResponse _ =>
      "Workflow Task completion intermediate page returned task data"

end DeliveryError

instance : Repr DeliveryError where
  reprPrec error _ := Std.Format.text error.render

private inductive PageResult where
  | accepted (response : Response)
  | bufferLost (error : ClientError)
  | failed (error : DeliveryError)

private def isBufferLost : ClientError → Bool
  | .transport error =>
      Temporal.Worker.RpcDetails.isWorkflowTaskCompletionBufferLost error
  | .invalidNamespaceResponse => false

private def waitForRetry
    (backoff : IO (Except Unit Unit)) : IO Bool := do
  try
    pure (← backoff).isOk
  catch _ =>
    pure false

private partial def sendPage
    (request : Request)
    (samePageRetries : Nat)
    (retryable : ClientError → Bool)
    (backoff : IO (Except Unit Unit))
    (send : Request → IO (Except ClientError Response)) : IO PageResult := do
  let result ← try
    send request
  catch _ =>
    return .failed .actionRaised
  match result with
  | .ok response => pure (.accepted response)
  | .error error =>
      if isBufferLost error then
        pure (.bufferLost error)
      else if samePageRetries > 0 && retryable error then
        if ← waitForRetry backoff then
          sendPage request (samePageRetries - 1) retryable backoff send
        else
          pure (.failed .retryDelay)
      else
        pure (.failed (.rpc error))

private def responseIsEmpty (response : Response) : Bool :=
  response.workflow_task.isNone && response.activity_tasks.isEmpty &&
    response.reset_history_event_id == 0

private def sameRequestWire (left right : Request) : Bool :=
  match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode
        left,
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode
        right
  with
  | .ok left, .ok right => left == right
  | _, _ => false

private def validPlan (pages : Array Request) : Bool := Id.run do
  if pages.isEmpty || pages.size > maximumPages then
    return false
  let finalPage := pages.back!
  for index in [0:pages.size] do
    let page := pages[index]!
    if page.page_number != pageNumber index then
      return false
    let final := index + 1 == pages.size
    if final then
      if page.intermediate_page then return false
    else
      if !page.intermediate_page || page.commands.isEmpty ||
          !sameRequestWire page
            (intermediatePage finalPage index page.commands) then
        return false
  true

private partial def deliverFrom
    (pages : Array Request)
    (index samePageRetries bufferLossRestarts : Nat)
    (retryable : ClientError → Bool)
    (backoff : IO (Except Unit Unit))
    (send : Request → IO (Except ClientError Response)) :
    IO (Except DeliveryError Response) := do
  let some request := pages[index]?
    | return .error .invalidPlan
  match ← sendPage request samePageRetries retryable backoff send with
  | .failed error => pure (.error error)
  | .bufferLost error =>
      if bufferLossRestarts == 0 then
        pure (.error (.bufferLost error))
      else if ← waitForRetry backoff then
        deliverFrom pages 0 samePageRetries (bufferLossRestarts - 1)
          retryable backoff send
      else
        pure (.error (.bufferLostRetryDelay error))
  | .accepted response =>
      if request.intermediate_page then
        if responseIsEmpty response then
          deliverFrom pages (index + 1) samePageRetries bufferLossRestarts
            retryable backoff send
        else
          pure (.error (.intermediateResponse response))
      else if index + 1 == pages.size then
        pure (.ok response)
      else
        pure (.error .invalidPlan)

/--
Send one frozen completion plan. Ordinary retryable failures resend only the
same immutable page. The canonical typed buffer-loss response takes priority
over that retry path and restarts the entire plan from page zero. Only the
final response is terminal; a nonempty intermediate response is returned to
the caller for exact transferred-token containment.
-/
def deliver
    (plan : Plan)
    (retryable : ClientError → Bool)
    (backoff : IO (Except Unit Unit))
    (send : Request → IO (Except ClientError Response))
    (samePageRetries : Nat := 2)
    (bufferLossRestarts : Nat := 2) :
    IO (Except DeliveryError Response) := do
  let pages := plan.requests
  if !validPlan pages then
    pure (.error .invalidPlan)
  else
    deliverFrom pages 0 samePageRetries bufferLossRestarts
      retryable backoff send

end Temporal.Worker.WorkflowTaskCompletion
