import Temporal.Worker.RpcDetails

namespace Temporal.Test.RpcDetails

open Temporal.Worker.RpcDetails

private abbrev RichStatus := _root_.google.rpc.Status
private abbrev AnyDetail := _root_.google.protobuf.Any

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def encodeStatus (status : RichStatus) : IO ByteArray :=
  match _root_.google.rpc.Status.encode status with
  | .ok bytes => pure bytes
  | .error error => fail s!"rich status encoding failed: {repr error}"

private def encodeBufferLost : IO ByteArray :=
  match
      _root_.temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure.encode {}
  with
  | .ok bytes => pure bytes
  | .error error => fail s!"buffer-lost detail encoding failed: {repr error}"

private def targetDetail (value : ByteArray) : AnyDetail := {
  type_url := workflowTaskCompletionBufferLostTypeUrl
  value
}

private def rpcError
    (outerCode : Grpc.Code) (details : Option ByteArray) :
    Temporal.Transport.CallError :=
  .rpc (Grpc.Status.error outerCode "peer failure") details

private def classified
    (innerCode : Int32) (details : Array AnyDetail)
    (outerCode : Grpc.Code := .aborted) : IO Bool := do
  let encoded ← encodeStatus {
    code := innerCode
    «message» := "typed peer failure"
    details
  }
  pure (isWorkflowTaskCompletionBufferLost (rpcError outerCode (some encoded)))

private def testCanonicalDetail : IO Unit := do
  let payload ← encodeBufferLost
  expect (← classified 10 #[targetDetail payload])
    "canonical buffer-lost status was not classified"
  expect (← classified 10 #[
      { type_url := "type.googleapis.com/example.Unrelated", value := bytes #[] },
      targetDetail payload,
    ]) "one canonical detail was rejected beside an unrelated detail"

private def testOuterEnvelope : IO Unit := do
  let payload ← encodeBufferLost
  let encoded ← encodeStatus {
    code := 10
    details := #[targetDetail payload]
  }
  expect (!(← classified 10 #[targetDetail payload] .unavailable))
    "non-ABORTED outer status was classified"
  expect (!isWorkflowTaskCompletionBufferLost
      (rpcError .aborted none))
    "missing binary status details were classified"
  expect (!isWorkflowTaskCompletionBufferLost
      (rpcError .aborted (some (encoded ++ bytes #[0x1a]))))
    "malformed rich status was classified"
  expect (!isWorkflowTaskCompletionBufferLost .channelClosed)
    "non-RPC transport failure was classified"

private def testInnerStatus : IO Unit := do
  let payload ← encodeBufferLost
  expect (!(← classified 9 #[targetDetail payload]))
    "wrong embedded status code was classified"
  expect (!(← classified 10 #[]))
    "status without a typed detail was classified"
  expect (!(← classified 10 #[{
      type_url := "type.googleapis.com/example.Unrelated"
      value := payload
    }])) "unrelated typed detail was classified"

private def testCanonicalTypeAndPayload : IO Unit := do
  let payload ← encodeBufferLost
  expect (!(← classified 10 #[{
      type_url := "example.com/temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure"
      value := payload
    }])) "noncanonical type URL was classified"
  expect (!(← classified 10 #[targetDetail (bytes #[0x0a])]))
    "malformed empty-message payload was classified"
  expect (!(← classified 10 #[targetDetail (bytes #[0x08, 0x01])]))
    "nonempty unknown fields were accepted as the canonical empty detail"

private def testDuplicateDetails : IO Unit := do
  let payload ← encodeBufferLost
  expect (!(← classified 10 #[targetDetail payload, targetDetail payload]))
    "duplicate canonical details were classified"
  expect (!(← classified 10 #[
      targetDetail payload,
      targetDetail (bytes #[0x0a]),
    ]))
    "valid and malformed duplicate details were classified"

def run : IO Unit := do
  testCanonicalDetail
  testOuterEnvelope
  testInnerStatus
  testCanonicalTypeAndPayload
  testDuplicateDetails
  IO.println "Temporal RPC detail tests passed"

end Temporal.Test.RpcDetails

def main : IO Unit :=
  Temporal.Test.RpcDetails.run
