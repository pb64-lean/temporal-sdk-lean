module

public section

/-!
# Temporal request and task-queue identities

Temporal clients conventionally allocate WorkflowService request IDs and
per-process task-queue suffixes as random UUIDv4 strings (the shape produced
by Java's `UUID.randomUUID()`).  This module keeps that UUIDv4 contract
independent of the Temporal wire declarations.
-/

namespace Temporal.Identifiers

private def hexDigit (value : Nat) : Char :=
  if value < 10 then Char.ofNat ('0'.toNat + value)
  else Char.ofNat ('a'.toNat + value - 10)

private def byteHex (byte : UInt8) : String :=
  String.singleton (hexDigit (byte.toNat / 16)) ++
    String.singleton (hexDigit (byte.toNat % 16))

private def uuidByte (bytes : ByteArray) (index : Nat) : UInt8 :=
  let byte := bytes[index]!
  if index == 6 then (byte &&& 0x0f) ||| 0x40
  else if index == 8 then (byte &&& 0x3f) ||| 0x80
  else byte

/-- Format exactly sixteen bytes as a lower-case RFC 4122 UUIDv4. -/
def uuidV4OfBytes? (bytes : ByteArray) : Option String :=
  if bytes.size == 16 then
    some <| String.join <| (List.range 16).map fun index =>
      let separator :=
        if index == 4 || index == 6 || index == 8 || index == 10 then
          "-"
        else
          ""
      separator ++ byteHex (uuidByte bytes index)
  else
    none

/-- Printable identifier characters: no C0/C1 controls and no DEL. -/
def isSafeCharacter (character : Char) : Bool :=
  let value := character.toNat
  0x20 <= value && (value < 0x7f || 0x9f < value)

/--
Nonempty, non-blank text without C0/C1 controls or DEL.  Namespaces, task
queues, worker identities, and workflow/activity type names must satisfy this
before they are sent to the server.
-/
def isSafeNonBlank (value : String) : Bool :=
  !value.isEmpty &&
    !value.toList.all Char.isWhitespace &&
    value.toList.all isSafeCharacter

/-- Allocate the same textual identity shape as Java's `UUID.randomUUID()`. -/
def randomUuidV4 : IO String := do
  let bytes ← IO.getRandomBytes 16
  match uuidV4OfBytes? bytes with
  | some uuid => pure uuid
  | none => throw (IO.userError "random source returned a short UUID")

end Temporal.Identifiers
