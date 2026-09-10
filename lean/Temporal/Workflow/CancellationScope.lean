module

public section

/-!
# Workflow operation cancellation scope

Temporal Workflow operations normally inherit the execution's root
cancellation request. A detached operation suppresses that automatic
propagation without changing its other lifecycle or parent-close behavior.
-/

namespace Temporal.Workflow

/-- Whether one outbound Workflow operation follows root cancellation. -/
inductive CancellationScope where
  | inherit
  | detached
  | local (id : Nat) (inheritsRoot : Bool)
deriving BEq, DecidableEq, Repr

def CancellationScope.followsRoot : CancellationScope → Bool
  | .inherit => true
  | .detached => false
  | .local _ inheritsRoot => inheritsRoot

end Temporal.Workflow
