import Lake
open Lake DSL

/-!
Lake provides the editor project model and a developer build. Bazel remains
the authoritative build system.
-/

package «temporal-sdk-lean»

@[default_target]
lean_lib «Temporal» where
  srcDir := "lean"
  roots := #[`Temporal]

