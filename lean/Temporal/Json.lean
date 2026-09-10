module

public import Lean.Data.Json.Parser

public section

/-!
# Strict JSON decoding

Lean's standard JSON parser stores object members directly in a tree map, so a
later duplicate silently replaces an earlier value. Durable SDK metadata must
instead be parsed strictly: every duplicate object key, including one nested in
an unknown field, makes the complete document invalid.

This parser deliberately reuses Lean's number and string decoders. Only the
recursive array/object driver is repeated, with a membership check before each
object insertion. The richer parse tree also preserves whether each number was
spelled with JSON's integer grammar or with a fraction/exponent; Lean's normal
`JsonNumber` representation alone loses that distinction. The outer parser
requires EOF, rejecting trailing JSON.
-/

namespace Temporal.Json

open Std.Internal.Parsec
open Std.Internal.Parsec.String

private abbrev Parser := Std.Internal.Parsec.String.Parser

/--
Duplicate-member handling is a caller-visible compatibility choice.  Durable
state uses `reject`; protocol adapters that must interoperate with last-wins
tree parsers (for example Jackson's default mode) use `lastWins`.
-/
inductive DuplicatePolicy where
  | reject
  | lastWins
deriving BEq, DecidableEq, Repr

/-- The lexical JSON number category exposed by Jackson's tree model. -/
inductive NumberSyntax where
  | integer
  | floating
deriving BEq, DecidableEq, Repr

/--
A strict JSON tree that retains numeric token syntax. `Lean.JsonNumber`
normalizes the arithmetic value enough that, for example, `1e0` cannot be
distinguished from `1`; durable metadata needs to make that distinction before
applying integer range checks.
-/
inductive Value where
  | null
  | boolean (value : Bool)
  | number (value : Lean.JsonNumber) (category : NumberSyntax)
  | string (value : String)
  | array (values : Array Value)
  | object (fields : Std.TreeMap.Raw String Value)

namespace Value

/-- Forget lexical number categories after strict validation. -/
partial def toJson : Value -> Lean.Json
  | .null => .null
  | .boolean value => .bool value
  | .number value _ => .num value
  | .string value => .str value
  | .array values => .arr (values.map toJson)
  | .object fields =>
      .obj (fields.foldl
        (fun output key value => output.insert key value.toJson) ∅)

/-- Return an integer only when the original JSON token used integer syntax. -/
def integer? : Value -> Option Int
  | .number value NumberSyntax.integer => some value.mantissa
  | _ => none

end Value

private def hexDigit (value : Nat) : Char :=
  if value < 10 then Char.ofNat ('0'.toNat + value)
  else Char.ofNat ('a'.toNat + value - 10)

private def escapeCharacter (character : Char) : String :=
  match character with
  | '"' => "\\\""
  | '\\' => "\\\\"
  | '\t' => "\\t"
  | '\n' => "\\n"
  | '\r' => "\\r"
  | other =>
      let value := other.toNat
      if value == 8 then "\\b"
      else if value == 12 then "\\f"
      else if value < 0x20 then
        "\\u00" ++ String.singleton (hexDigit (value / 16)) ++
          String.singleton (hexDigit (value % 16))
      else String.singleton other

/-- RFC 8259 string quoting, including every control scalar. -/
def quote (value : String) : String :=
  "\"" ++ String.join (value.toList.map escapeCharacter) ++ "\""

mutual

  private partial def arrayCore
      (policy : DuplicatePolicy) (values : Array Value) : Parser (Array Value) := do
    let value ← anyCore policy
    let values := values.push value
    let delimiter ← any
    if delimiter == ']' then
      ws
      pure values
    else if delimiter == ',' then
      ws
      arrayCore policy values
    else
      fail "unexpected character in array"

  private partial def objectCore
      (policy : DuplicatePolicy) (fields : Std.TreeMap.Raw String Value) :
      Parser (Std.TreeMap.Raw String Value) := do
    let quote ← any
    if quote != '"' then fail "expected object key"
    let key ← Lean.Json.Parser.str
    ws
    let colon ← any
    if colon != ':' then fail "expected ':'"
    ws
    if policy == .reject && fields.contains key then
      fail s!"duplicate object key '{key}'"
    let value ← anyCore policy
    let fields := fields.insert key value
    let delimiter ← any
    if delimiter == '}' then
      ws
      pure fields
    else if delimiter == ',' then
      ws
      objectCore policy fields
    else
      fail "unexpected character in object"

  private partial def anyCore (policy : DuplicatePolicy) : Parser Value := do
    let leading ← peek!
    if leading == '[' then
      skip
      ws
      if (← peek!) == ']' then
        skip
        ws
        pure (.array #[])
      else
        pure (.array (← arrayCore policy #[]))
    else if leading == '{' then
      skip
      ws
      if (← peek!) == '}' then
        skip
        ws
        pure (.object ∅)
      else
        pure (.object (← objectCore policy ∅))
    else if leading == '"' then
      skip
      let value ← Lean.Json.Parser.str
      ws
      pure (.string value)
    else if leading == 'f' then
      skipString "false"
      ws
      pure (.boolean false)
    else if leading == 't' then
      skipString "true"
      ws
      pure (.boolean true)
    else if leading == 'n' then
      skipString "null"
      ws
      pure .null
    else if leading == '-' || ('0' <= leading && leading <= '9') then
      -- `numWithDecimals` leaves an exponent marker unconsumed. Its result has
      -- exponent zero exactly for the integer-token branch of that parser;
      -- seeing an explicit `e`/`E` always makes the token floating syntax,
      -- including `1e0` and `1E+0`.
      let base ← Lean.Json.Parser.numWithDecimals
      let usedFraction := base.exponent != 0
      let usedExponent ←
        if ← isEof then
          pure false
        else
          let next ← peek!
          pure (next == 'e' || next == 'E')
      let value ← Lean.Json.Parser.exponent base
      ws
      let category := if usedFraction || usedExponent then
        NumberSyntax.floating
      else
        NumberSyntax.integer
      pure (.number value category)
    else
      fail "unexpected input"

end

private def complete (policy : DuplicatePolicy) : Parser Value := do
  ws
  let value ← anyCore policy
  eof
  pure value

/--
Parse exactly one JSON value, retaining each number's lexical category while
rejecting duplicate keys at every depth.
-/
def parseValue (document : String) : Except String Value :=
  Parser.run (complete .reject) document

/-- Parse strict JSON and forget numeric token syntax. -/
def parse (document : String) : Except String Lean.Json :=
  (parseValue document).map Value.toJson

/--
Parse one complete JSON value with Jackson's default duplicate-member
semantics, retaining number-token syntax.  This is deliberately separate from
`parseValue`: durable metadata must never opt into last-wins parsing.
-/
def parseValueLastWins (document : String) : Except String Value :=
  Parser.run (complete .lastWins) document

/-- Jackson-compatible tree parsing for protocol adapters. -/
def parseLastWins (document : String) : Except String Lean.Json :=
  (parseValueLastWins document).map Value.toJson

end Temporal.Json
