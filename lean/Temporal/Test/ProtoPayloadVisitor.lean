import Temporal.ProtoPayloadVisitor
import Temporal.Api.Workflowservice.V1.service

namespace Temporal.Test.ProtoPayloadVisitor

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def payload (value : String) : Temporal.Payloads.Payload := {
  metadata := ({} : Std.HashMap String ByteArray)
    |>.insert "encoding" "binary/plain".toUTF8
  data := value.toUTF8
}

private def isMarked (value : Temporal.Payloads.Payload) : Bool :=
  value.metadata.get? "visited" == some "yes".toUTF8

def run : IO Unit := do
  let schema ← match Temporal.ProtoPayloadVisitor.Schema.create
      _root_.Temporal.Api.Workflowservice.V1.FileDescriptors.service_files with
    | .ok schema => pure schema
    | .error error => fail s!"schema creation failed: {repr error}"
  let calls ← IO.mkRef (#[] : Array Nat)
  expect (schema.methodTypes? "temporal.api.workflowservice.v1.WorkflowService"
      "StartWorkflowExecution" == some (
        "temporal.api.workflowservice.v1.StartWorkflowExecutionRequest",
        "temporal.api.workflowservice.v1.StartWorkflowExecutionResponse"))
    "schema omitted the canonical WorkflowService method signature"
  let visitor : Temporal.ProtoPayloadVisitor.Visitor := fun payloads => do
    calls.modify (·.push payloads.payloads.size)
    pure (.ok { payloads := payloads.payloads.map fun value =>
      { value with metadata := value.metadata.insert "visited" "yes".toUTF8 } })
  let request : _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest := {
    «namespace» := "default"
    workflow_id := "visitor-workflow"
    input := some {
      payloads := #[payload "arg-1", payload "arg-2"]
      «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 99
        #[Protobuf.Encoding.ProtoVal.LEN (ByteSlice.ofByteArray "future-field".toUTF8)]
    }
    memo := some { fields := (({} : Std.HashMap String Temporal.Payloads.Payload)
      |>.insert "memo" (payload "memo")) }
    header := some { fields := (({} : Std.HashMap String Temporal.Payloads.Payload)
      |>.insert "header" (payload "header")) }
    search_attributes := some {
      indexed_fields := (({} : Std.HashMap String Temporal.Payloads.Payload)
        |>.insert "KeywordField" (payload "search"))
    }
  }
  let encoded ← match _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encode
      request with
    | .ok encoded => pure encoded
    | .error error => fail s!"request encode failed: {error}"
  let visited ← match ← Temporal.ProtoPayloadVisitor.visit schema
      "temporal.api.workflowservice.v1.StartWorkflowExecutionRequest" encoded visitor with
    | .ok visited => pure visited
    | .error error => fail s!"request visit failed: {repr error}"
  let decoded ← match
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.decode visited with
    | .ok decoded => pure decoded
    | .error error => fail s!"visited request decode failed: {error}"
  expect (decoded.input.any fun input =>
      input.payloads.size == 2 && input.payloads.all isMarked)
    "visitor missed repeated Workflow input Payloads"
  expect (decoded.inputD.«Unknown.Fields».contains 99)
    "a visitor replacing payloads dropped an unknown field from their wrapper"
  expect (decoded.memo.any fun memo => memo.fields.valuesArray.all isMarked)
    "visitor missed Memo map Payloads"
  expect (decoded.header.any fun header => header.fields.valuesArray.all isMarked)
    "visitor missed Header map Payloads"
  expect (decoded.search_attributes.any fun attributes =>
      attributes.indexed_fields.valuesArray.all isMarked)
    "visitor missed Search Attribute map Payloads"
  expect ((← calls.get).mergeSort (· < ·) == #[1, 1, 1, 2])
    "visitor did not preserve Payloads sequence batching"

  calls.set #[]
  let updateRequest : _root_.temporal.api.update.v1.Request := {
    input := some {
      name := "update"
      args := some { payloads := #[payload "update-arg"] }
    }
  }
  let updateBytes ← match _root_.temporal.api.update.v1.Request.encode updateRequest with
    | .ok bytes => pure bytes
    | .error error => fail s!"Update request encode failed: {error}"
  let protocolMessage : _root_.temporal.api.protocol.v1.Message := {
    id := "message-1"
    protocol_instance_id := "update-1"
    body := some {
      type_url := "type.googleapis.com/temporal.api.update.v1.Request"
      value := updateBytes
    }
  }
  let protocolBytes ← match _root_.temporal.api.protocol.v1.Message.encode protocolMessage with
    | .ok bytes => pure bytes
    | .error error => fail s!"protocol message encode failed: {error}"
  let visitedProtocol ← match ← Temporal.ProtoPayloadVisitor.visit schema
      "temporal.api.protocol.v1.Message" protocolBytes visitor with
    | .ok bytes => pure bytes
    | .error error => fail s!"protocol message visit failed: {repr error}"
  let decodedProtocol ← match _root_.temporal.api.protocol.v1.Message.decode visitedProtocol with
    | .ok decoded => pure decoded
    | .error error => fail s!"visited protocol decode failed: {error}"
  let some body := decodedProtocol.body
    | fail "visited protocol message lost its Any body"
  let decodedUpdate ← match _root_.temporal.api.update.v1.Request.decode body.value with
    | .ok decoded => pure decoded
    | .error error => fail s!"visited Any body decode failed: {error}"
  expect (decodedUpdate.input.bind (·.args) |>.any fun args =>
      args.payloads.size == 1 && isMarked args.payloads[0]! &&
        args.payloads[0]!.data == "update-arg".toUTF8)
    "visitor missed Payloads packed in google.protobuf.Any"
  expect ((← calls.get) == #[1])
    "Any traversal changed sequence visit cardinality"

  calls.set #[]
  let opaqueMessage : _root_.temporal.api.protocol.v1.Message := {
    id := "opaque"
    body := some {
      type_url := "type.example.com/acme.custom.Message"
      value := ByteArray.mk #[8, 1]
    }
  }
  let opaqueBytes ← match _root_.temporal.api.protocol.v1.Message.encode opaqueMessage with
    | .ok bytes => pure bytes
    | .error error => fail s!"opaque Any encode failed: {error}"
  let visitedOpaque ← match ← Temporal.ProtoPayloadVisitor.visit schema
      "temporal.api.protocol.v1.Message" opaqueBytes visitor with
    | .ok bytes => pure bytes
    | .error error => fail s!"opaque Any visit failed: {repr error}"
  let decodedOpaque ← match _root_.temporal.api.protocol.v1.Message.decode visitedOpaque with
    | .ok decoded => pure decoded
    | .error error => fail s!"opaque Any decode failed: {error}"
  expect (decodedOpaque.body.any fun body =>
      body.type_url == "type.example.com/acme.custom.Message" &&
        body.value == ByteArray.mk #[8, 1])
    "visitor changed an unknown Any payload"
  expect ((← calls.get).isEmpty)
    "visitor interpreted an unknown Any payload as a Temporal Payload"

  let scopedVisitor (scope : String) : Temporal.ProtoPayloadVisitor.Visitor :=
    fun payloads => pure (.ok {
      payloads := payloads.payloads.map fun value => {
        value with metadata := value.metadata.insert "scope" scope.toUTF8
      }
    })
  let completion :
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest := {
    task_token := ByteArray.mk #[1]
    commands := #[
      {
        command_type := .COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION
        attributes := some (.start_child_workflow_execution_command_attributes {
          workflow_id := "child-1"
          workflow_type := some { name := "ChildWorkflow" }
          input := some { payloads := #[payload "child-input"] }
        })
      },
      {
        command_type := .COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
        attributes := some (.complete_workflow_execution_command_attributes {
          result := some { payloads := #[payload "root-result"] }
        })
      }
    ]
  }
  let completionBytes ← match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode
        completion with
    | .ok bytes => pure bytes
    | .error error => fail s!"scoped completion encode failed: {error}"
  let scopedBytes ← match ← Temporal.ProtoPayloadVisitor.visitWithContextHook
      schema "temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest"
      completionBytes (scopedVisitor "root")
      (fun messageName _ inherited =>
        if messageName ==
            "temporal.api.command.v1.StartChildWorkflowExecutionCommandAttributes" then
          scopedVisitor "child"
        else inherited) with
    | .ok bytes => pure bytes
    | .error error => fail s!"scoped completion visit failed: {repr error}"
  let scopedCompletion ← match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.decode
        scopedBytes with
    | .ok completion => pure completion
    | .error error => fail s!"scoped completion decode failed: {error}"
  let childScope := scopedCompletion.commands[0]?.bind fun command =>
    match command.attributes with
    | some (.start_child_workflow_execution_command_attributes attributes) =>
        attributes.input.bind (·.payloads[0]?) |>.bind (·.metadata.get? "scope")
    | _ => none
  let rootScope := scopedCompletion.commands[1]?.bind fun command =>
    match command.attributes with
    | some (.complete_workflow_execution_command_attributes attributes) =>
        attributes.result.bind (·.payloads[0]?) |>.bind (·.metadata.get? "scope")
    | _ => none
  expect (childScope == some "child".toUTF8 && rootScope == some "root".toUTF8)
    "payload traversal leaked a subtree context into its sibling"

end Temporal.Test.ProtoPayloadVisitor

def main : IO Unit := Temporal.Test.ProtoPayloadVisitor.run
