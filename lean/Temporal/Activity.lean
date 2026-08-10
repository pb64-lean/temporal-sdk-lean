import Temporal.Payloads

/-!
# Typed Activity contract

An Activity definition is the shared, language-level identity and payload
contract used by Workflow callers and Worker registration.  Execution policy
and task ownership remain outside this value.
-/

namespace Temporal.Activity

/--
Stable Activity name and the codecs for its input and successful output. The
name is durable Workflow History identity and must remain safe and nonblank;
the Workflow and Worker boundaries validate it before use.
-/
structure Definition (Input Output : Type) where
  name : String
  inputCodec : Temporal.Payloads.Codec Input
  outputCodec : Temporal.Payloads.Codec Output

end Temporal.Activity
