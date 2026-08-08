import Temporal.Json

namespace Temporal.Test.Json

private def assertTrue (condition : Bool) (message : String) : IO Unit := do
  unless condition do throw (IO.userError message)

private def accepts (document : String) : Bool :=
  (Temporal.Json.parse document).isOk

private def isIntegerToken (document : String) : Bool :=
  match Temporal.Json.parseValue document with
  | .ok (.number _ Temporal.Json.NumberSyntax.integer) => true
  | _ => false

def main : IO Unit := do
  assertTrue (Temporal.Json.quote "a\n\"b\\c" ==
      "\"a\\n\\\"b\\\\c\"")
    "strict JSON string quoting changed"
  assertTrue (accepts "{\"a\":1,\"nested\":{\"b\":2},\"array\":[true,null]}")
    "valid strict JSON was rejected"
  assertTrue (!accepts "{\"a\":1,\"a\":2}")
    "duplicate top-level key was accepted"
  assertTrue (
      match Temporal.Json.parseLastWins "{\"a\":1,\"a\":2}" with
      | .ok value => value.getObjValD "a" == Lean.Json.num 2
      | .error _ => false)
    "last-wins protocol parsing did not retain the later duplicate member"
  assertTrue (!accepts "{\"unknown\":{\"a\":1,\"a\":2}}")
    "duplicate nested key was accepted"
  assertTrue (!accepts "[{\"a\":1,\"a\":2}]")
    "duplicate key inside an array was accepted"
  assertTrue (!accepts "{\"a\":1} {\"b\":2}")
    "trailing JSON value was accepted"
  assertTrue (isIntegerToken "0" && isIntegerToken "-0" && isIntegerToken "123")
    "JSON integer tokens lost their lexical category"
  assertTrue (!isIntegerToken "1.0" && !isIntegerToken "-0.0" &&
      !isIntegerToken "1e0" && !isIntegerToken "1E+0" &&
      !isIntegerToken "1e-0")
    "fraction/exponent token was classified as an integer"
  IO.println "strict JSON tests passed"

end Temporal.Test.Json

def main : IO Unit := Temporal.Test.Json.main
