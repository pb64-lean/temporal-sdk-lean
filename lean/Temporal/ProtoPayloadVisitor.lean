module

public import Temporal.Payloads
public import Grpc.Services.Reflection
public import Protobuf.Google.descriptor

public section

/-!
# Schema-guided Temporal payload traversal

Temporal payloads occur throughout deeply nested API messages, including
protocol messages packed in `google.protobuf.Any`. This module traverses the
protobuf wire representation using the canonical descriptors emitted by
grpc-lean, so new non-payload fields remain transparent and unknown fields are
preserved without maintaining a second copy of Temporal's schemas.
-/

namespace Temporal.ProtoPayloadVisitor

abbrev Payloads := Temporal.Payloads.Payloads
abbrev FileDescriptor := Grpc.Services.Reflection.FileDescriptor

inductive Error where
  | invalidDescriptor (file detail : String)
  | unknownMessage (name : String)
  | malformedWire (messageName detail : String)
  | payloadDecode (messageName detail : String)
  | visitorCardinality (messageName : String) (expected actual : Nat)
  | visitorFailure (detail : String)
  | recursionLimit (messageName : String)
deriving BEq, Repr

structure Message where
  fields : Std.HashMap Nat String := {}

structure Schema where
  messages : Std.HashMap String Message
  methods : Std.HashMap String (String × String) := {}

private def methodKey (service method : String) : String :=
  s!"/{service}/{method}"

private def normalizeName (name : String) : String :=
  if name.startsWith "." then (name.drop 1).toString else name

private partial def collectMessage
    (pathPrefix : String) (descriptor : google.protobuf.DescriptorProto)
    (messages : Std.HashMap String Message) : Std.HashMap String Message :=
  let name := if pathPrefix.isEmpty then descriptor.nameD
    else s!"{pathPrefix}.{descriptor.nameD}"
  let fields := descriptor.field.foldl (init := {}) fun fields field =>
    if field.type == some .TYPE_MESSAGE then
      match field.number, field.type_name with
      | some number, some typeName =>
          if number > 0 then
            fields.insert number.toNatClampNeg (normalizeName typeName)
          else fields
      | _, _ => fields
    else
      fields
  descriptor.nested_type.foldl
    (fun messages nested => collectMessage name nested messages)
    (messages.insert name { fields })

/-- Build a message graph from grpc-lean's canonical embedded descriptors. -/
def Schema.create (files : Array FileDescriptor) : Except Error Schema := do
  let mut messages : Std.HashMap String Message := {}
  let mut methods : Std.HashMap String (String × String) := {}
  for file in files do
    let descriptor ← google.protobuf.FileDescriptorProto.decode
        file.fileDescriptorProto
      |>.mapError fun error => .invalidDescriptor file.name (toString error)
    let packageName := descriptor.packageD
    for messageDescriptor in descriptor.message_type do
      messages := collectMessage packageName messageDescriptor messages
    for service in descriptor.service do
      let serviceName := if packageName.isEmpty then service.nameD
        else s!"{packageName}.{service.nameD}"
      for method in service.method do
        if let some methodName := method.name then
          if let some inputType := method.input_type then
            if let some outputType := method.output_type then
              methods := methods.insert (methodKey serviceName methodName)
                (normalizeName inputType, normalizeName outputType)
  pure { messages, methods }

def Schema.methodTypes?
    (schema : Schema) (service method : String) : Option (String × String) :=
  schema.methods.get? (methodKey service method)

abbrev Visitor := Payloads → IO (Except String Payloads)
abbrev ContextHook := String → ByteArray → Visitor → Visitor

/-- Indexed values must remain inline for the server to index them. Scope the
exception to the SearchAttributes subtree, including nested child commands. -/
def storageHook (hook : ContextHook := fun _ _ visitor => visitor) : ContextHook :=
  fun messageName bytes inherited =>
    if messageName == "temporal.api.common.v1.SearchAttributes" then
      fun payloads => pure (.ok payloads)
    else hook messageName bytes inherited

private def decodeWire
    (messageName : String) (bytes : ByteArray) : Except Error Protobuf.Encoding.Message := do
  let parsed := Binary.Get.run
    (Protobuf.Encoding.getMessageWithOptions {} 0) bytes |>.toExcept
  Protobuf.Encoding.protoDecodeParseResultExcept parsed
    |>.mapError fun error => .malformedWire messageName (toString error)

private def encodeWire
    (wireMessage : Protobuf.Encoding.Message) : Except Error ByteArray :=
  pure (Binary.Put.run (Binary.put wireMessage))

private def visitPayloads
    (messageName : String) (bytes : ByteArray) (visitor : Visitor) :
    IO (Except Error ByteArray) := do
  let payloads ← match _root_.temporal.api.common.v1.Payloads.decode bytes with
    | .ok payloads => pure payloads
    | .error error => return .error (.payloadDecode messageName (toString error))
  let visited ← match ← visitor payloads with
    | .ok visited => pure visited
    | .error detail => return .error (.visitorFailure detail)
  if visited.payloads.size != payloads.payloads.size then
    return .error (.visitorCardinality messageName
      payloads.payloads.size visited.payloads.size)
  pure <| _root_.temporal.api.common.v1.Payloads.encodeWithOptions
      Protobuf.Encoding.EncodeOptions.withDeterministic
      { payloads with payloads := visited.payloads }
    |>.mapError fun error => .payloadDecode messageName (toString error)

private def visitPayload
    (messageName : String) (bytes : ByteArray) (visitor : Visitor) :
    IO (Except Error ByteArray) := do
  let payload ← match _root_.temporal.api.common.v1.Payload.decode bytes with
    | .ok payload => pure payload
    | .error error => return .error (.payloadDecode messageName (toString error))
  let visited ← match ← visitor { payloads := #[payload] } with
    | .ok visited => pure visited
    | .error detail => return .error (.visitorFailure detail)
  if visited.payloads.size != 1 then
    return .error (.visitorCardinality messageName 1 visited.payloads.size)
  pure <| _root_.temporal.api.common.v1.Payload.encodeWithOptions
      Protobuf.Encoding.EncodeOptions.withDeterministic visited.payloads[0]!
    |>.mapError fun error => .payloadDecode messageName (toString error)

private def anyTypeName? (wireMessage : Protobuf.Encoding.Message) : Option String := do
  let record ← wireMessage.records.find? (·.fieldNum == 1)
  let bytes ← record.value.isLEN?
  let value ← String.fromUTF8? bytes
  let name := (value.splitOn "/").getLast?
  name

private partial def visitMessage
    (schema : Schema) (messageName : String) (bytes : ByteArray)
    (visitor : Visitor) (hook : ContextHook) (depth : Nat) :
    IO (Except Error ByteArray) := do
  if depth > 100 then return .error (.recursionLimit messageName)
  if messageName == "temporal.api.common.v1.Payloads" then
    return ← visitPayloads messageName bytes visitor
  if messageName == "temporal.api.common.v1.Payload" then
    return ← visitPayload messageName bytes visitor
  let visitor := hook messageName bytes visitor
  let descriptor ← match schema.messages.get? messageName with
    | some descriptor => pure descriptor
    | none => return .error (.unknownMessage messageName)
  let wireMessage ← match decodeWire messageName bytes with
    | .ok wireMessage => pure wireMessage
    | .error error => return .error error
  let anyType := if messageName == "google.protobuf.Any" then
      anyTypeName? wireMessage |>.filter schema.messages.contains
    else none
  let mut records := #[]
  for record in wireMessage.records do
    let childType := if messageName == "google.protobuf.Any" && record.fieldNum == 2
        then anyType
        else descriptor.fields.get? record.fieldNum
    match childType, record.value with
    | some childType, .LEN childBytes =>
        let visited ← match ← visitMessage schema (normalizeName childType)
            childBytes.toByteArray visitor hook (depth + 1) with
          | .ok visited => pure visited
          | .error error => return .error error
        records := records.push { record with value := .LEN (ByteSlice.ofByteArray visited) }
    | _, _ => records := records.push record
  pure <| encodeWire { records }

/--
Visit every canonical `Payload` or `Payloads` nested under one protobuf
message. The result can be decoded back into the same generated message type.
-/
def visit
    (schema : Schema) (rootMessage : String) (bytes : ByteArray)
    (visitor : Visitor) : IO (Except Error ByteArray) :=
  visitMessage schema (normalizeName rootMessage) bytes visitor
    (fun _ _ visitor => visitor) 0

/--
Visit payloads while allowing an enclosing message to replace the visitor for
its own protobuf subtree. The replacement is scoped to that subtree, so sibling
messages retain their inherited visitor.
-/
def visitWithContextHook
    (schema : Schema) (rootMessage : String) (bytes : ByteArray)
    (visitor : Visitor) (hook : ContextHook) : IO (Except Error ByteArray) :=
  visitMessage schema (normalizeName rootMessage) bytes visitor hook 0

end Temporal.ProtoPayloadVisitor
