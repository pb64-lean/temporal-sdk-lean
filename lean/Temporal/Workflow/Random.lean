module

public import Temporal.Identifiers

public section

/-!
# Deterministic Workflow randomness

Temporal histories persist the random seed chosen from a Workflow Run ID, so
the hash and generator below are compatibility formats rather than replaceable
implementation details. They reproduce SDK Core's zero-key `SipHasher13` hash
of a Rust `str` and the language layer's `Pcg64Mcg::seed_from_u64` stream.
-/

namespace Temporal.Workflow.Random

private def rotateLeft64 (value : UInt64) (amount : Nat) : UInt64 :=
  let amount := amount % 64
  if amount == 0 then value
  else
    (value <<< UInt64.ofNat amount) |||
      (value >>> UInt64.ofNat (64 - amount))

private def rotateRight64 (value : UInt64) (amount : Nat) : UInt64 :=
  let amount := amount % 64
  if amount == 0 then value
  else
    (value >>> UInt64.ofNat amount) |||
      (value <<< UInt64.ofNat (64 - amount))

private def rotateRight32 (value : UInt64) (amount : Nat) : UInt64 :=
  let amount := amount % 32
  let value := value &&& 0xffff_ffff
  if amount == 0 then value
  else
    ((value >>> UInt64.ofNat amount) |||
      (value <<< UInt64.ofNat (32 - amount))) &&& 0xffff_ffff

private structure SipState where
  v0 : UInt64
  v1 : UInt64
  v2 : UInt64
  v3 : UInt64

private def SipState.round (state : SipState) : SipState :=
  let v0 := state.v0 + state.v1
  let v1 := rotateLeft64 state.v1 13 ^^^ v0
  let v0 := rotateLeft64 v0 32
  let v2 := state.v2 + state.v3
  let v3 := rotateLeft64 state.v3 16 ^^^ v2
  let v0 := v0 + v3
  let v3 := rotateLeft64 v3 21 ^^^ v0
  let v2 := v2 + v1
  let v1 := rotateLeft64 v1 17 ^^^ v2
  let v2 := rotateLeft64 v2 32
  { v0, v1, v2, v3 }

private def SipState.absorb (state : SipState) (word : UInt64) : SipState :=
  let state := { state with v3 := state.v3 ^^^ word }
  let state := state.round
  { state with v0 := state.v0 ^^^ word }

private def littleEndianWord
    (bytes : ByteArray) (start count : Nat) : UInt64 :=
  (List.range count).foldl (fun word offset =>
    word ||| (UInt64.ofNat (bytes[start + offset]!).toNat <<<
      UInt64.ofNat (8 * offset))) 0

private def sipHash13 (bytes : ByteArray) : UInt64 :=
  let initial : SipState := {
    v0 := 0x736f_6d65_7073_6575
    v1 := 0x646f_7261_6e64_6f6d
    v2 := 0x6c79_6765_6e65_7261
    v3 := 0x7465_6462_7974_6573
  }
  let blockCount := bytes.size / 8
  let state := (List.range blockCount).foldl (fun state block =>
    state.absorb (littleEndianWord bytes (block * 8) 8)) initial
  let tail := littleEndianWord bytes (blockCount * 8) (bytes.size % 8)
  let finalWord :=
    (UInt64.ofNat (bytes.size % 256) <<< 56) ||| tail
  let state := state.absorb finalWord
  let state := { state with v2 := state.v2 ^^^ 0xff }
  let state := state.round.round.round
  state.v0 ^^^ state.v1 ^^^ state.v2 ^^^ state.v3

/--
Derive SDK Core's immutable Workflow randomness seed from the Run ID. Rust's
`Hash for str` writes the UTF-8 bytes followed by the `0xff` domain separator.
-/
def seedOfRunId (runId : String) : UInt64 :=
  sipHash13 (runId.toUTF8.push 0xff)

/-- Immutable state of SDK Core's frozen `Pcg64Mcg` stream. -/
structure Generator where
  private mk ::
  private state : Nat
deriving BEq, Repr

namespace Generator

private def pcg32SeedWord (state : UInt64) : UInt64 × UInt64 :=
  let state := state * 0x5851_f42d_4c95_7f2d + 0xa176_54e4_6fbe_17f3
  let xorshifted := (((state >>> 18) ^^^ state) >>> 27) &&& 0xffff_ffff
  let rotation := (state >>> 59).toNat
  (rotateRight32 xorshifted rotation, state)

/-- Reproduce `Pcg64Mcg::seed_from_u64`, including Rand's PCG32 expansion. -/
def seed (value : UInt64) : Generator :=
  let (word0, state) := pcg32SeedWord value
  let (word1, state) := pcg32SeedWord state
  let (word2, state) := pcg32SeedWord state
  let (word3, _) := pcg32SeedWord state
  let expanded := word0.toNat + word1.toNat * 2 ^ 32 +
    word2.toNat * 2 ^ 64 + word3.toNat * 2 ^ 96
  .mk (if expanded % 2 == 0 then expanded + 1 else expanded)

private def modulus128 : Nat := 2 ^ 128
private def wordBase : Nat := 2 ^ 64
private def rotationBase : Nat := 2 ^ 122
private def multiplier128 : Nat :=
  0x2360_ed05_1fc6_5da4_4385_df64_9fcc_f645

/-- Draw one `u64` and return the independently advanced generator. -/
def nextUInt64 (generator : Generator) : UInt64 × Generator :=
  let state := (generator.state * multiplier128) % modulus128
  let low := UInt64.ofNat state
  let high := UInt64.ofNat (state / wordBase)
  let value := rotateRight64 (high ^^^ low) (state / rotationBase)
  (value, .mk state)

private def appendBigEndianWord
    (bytes : ByteArray) (word : UInt64) : ByteArray :=
  (List.range 8).foldl (fun bytes index =>
    bytes.push <| UInt8.ofNat
      (word >>> UInt64.ofNat (8 * (7 - index))).toNat) bytes

private def uuidV4OfWords (low high : UInt64) : String :=
  let bytes := appendBigEndianWord
    (appendBigEndianWord ByteArray.empty high) low
  (Temporal.Identifiers.uuidV4OfBytes? bytes).getD ""

/--
Draw and format one UUIDv4 exactly like SDK Core's random `u128` path. Rand
places the first draw in the low 64 bits and the second in the high 64 bits;
Core then serializes that `u128` in big-endian order before UUID masking.
-/
def nextUuidV4 (generator : Generator) : String × Generator :=
  let (low, generator) := generator.nextUInt64
  let (high, generator) := generator.nextUInt64
  (uuidV4OfWords low high, generator)

end Generator

end Temporal.Workflow.Random
