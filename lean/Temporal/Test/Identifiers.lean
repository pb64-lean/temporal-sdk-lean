import Temporal.Identifiers

namespace Temporal.Test.Identifiers

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

def main : IO Unit := do
  expectEq
    (Temporal.Identifiers.uuidV4OfBytes?
      (ByteArray.mk (Array.replicate 16 0)))
    (some "00000000-0000-4000-8000-000000000000")
    "UUID formatter did not set the Java-compatible version and variant"
  expectEq
    (Temporal.Identifiers.uuidV4OfBytes?
      (ByteArray.mk (Array.replicate 15 0)))
    none
    "UUID formatter accepted a short entropy source"
  IO.println "Temporal identity tests passed"

end Temporal.Test.Identifiers

def main : IO Unit :=
  Temporal.Test.Identifiers.main
