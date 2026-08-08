import Lake
open Lake DSL

/-!
Lake provides the editor project model and a developer build. Bazel remains
the authoritative build system.
-/

package «temporal-sdk-lean»

/- Keep the explicitly listed Lake-compatible roots.  Modules that reach the
   gRPC or TLS runtimes (the transport call/channel layer and trust-anchor
   loading) remain in the authoritative Bazel graph. -/
@[default_target]
lean_lib «TemporalCore» where
  srcDir := "lean"
  roots := #[
    `Temporal.Json,
    `Temporal.Cancellation,
    `Temporal.Identifiers,
    `Temporal.Net.Native,
    `Temporal.Net.Posix,
    `Temporal.Net.Resolver,
    `Temporal.Transport.Endpoint,
    `Temporal.Transport.ChannelLease,
    `Temporal.Transport.ChannelOwner
  ]
