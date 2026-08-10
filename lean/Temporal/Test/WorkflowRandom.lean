import Temporal.Workflow.Random

namespace Temporal.Test.WorkflowRandom

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def testRunIdSeeds : IO Unit := do
  -- Generated independently with pinned siphasher 1.0.3 by calling Rust's
  -- `Hash for str` through a zero-key `SipHasher13`.
  expectEq (Temporal.Workflow.Random.seedOfRunId "")
    3476900567878811119 "empty Run ID seed"
  expectEq (Temporal.Workflow.Random.seedOfRunId "run-1")
    13079098122894003206 "ASCII Run ID seed"
  expectEq
    (Temporal.Workflow.Random.seedOfRunId
      "00000000-0000-0000-0000-000000000000")
    13908316863725478721 "UUID-shaped Run ID seed"
  expectEq (Temporal.Workflow.Random.seedOfRunId "réset-🚀")
    12812414107190229181 "UTF-8 Run ID seed"

private def draws
    (generator : Temporal.Workflow.Random.Generator) (count : Nat) :
    Array UInt64 :=
  (List.range count).foldl (fun (values, generator) _ =>
    let (value, generator) := generator.nextUInt64
    (values.push value, generator)) (#[], generator) |>.1

private def testPcgStream : IO Unit := do
  -- Generated independently with rand_core 0.10.1 and rand_pcg 0.10.2 using
  -- `Pcg64Mcg::seed_from_u64` followed by `next_u64`.
  expectEq
    (draws (Temporal.Workflow.Random.Generator.seed 0) 6)
    #[6198063878555692194, 15457584781082106573,
      6494991894978360344, 12530309796461501907,
      2790499775479694848, 7289598312327249747]
    "seed-zero PCG64-MCG stream"
  expectEq
    (draws (Temporal.Workflow.Random.Generator.seed 42) 6)
    #[10580897095847554459, 2459073333136617071,
      6565857352388044582, 4158018624955442615,
      2169648587484872557, 6551488161959751673]
    "seed-42 PCG64-MCG stream"
  expectEq
    (draws (Temporal.Workflow.Random.Generator.seed
      (Temporal.Workflow.Random.seedOfRunId "run-1")) 3)
    #[2894927312869728689, 4181109170771128496, 10708294157654469545]
    "Run-ID-seeded PCG64-MCG stream"

private def testUuidOrdering : IO Unit := do
  let generator := Temporal.Workflow.Random.Generator.seed 0
  let (uuid, generator) := generator.nextUuidV4
  expectEq uuid "d6845f75-e9e2-4acd-9603-f242407deca2"
    "seed-zero UUIDv4"
  let (third, _) := generator.nextUInt64
  expectEq third 6494991894978360344
    "UUIDv4 did not consume exactly two draws"
  let (uuid, _) :=
    (Temporal.Workflow.Random.Generator.seed 42).nextUuidV4
  expectEq uuid "2220622a-f23e-4e6f-92d6-e5d942f4ad9b"
    "seed-42 UUIDv4 word ordering"

def main : IO Unit := do
  testRunIdSeeds
  testPcgStream
  testUuidOrdering
  IO.println "Temporal Workflow random tests passed"

end Temporal.Test.WorkflowRandom

def main : IO Unit :=
  Temporal.Test.WorkflowRandom.main
