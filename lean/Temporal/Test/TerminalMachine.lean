import Temporal.Workflow.Machine.Terminal

namespace Temporal.Test.TerminalMachine

open Temporal.Workflow.Command
open Temporal.Workflow.Machine.Terminal

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectOk
    (actual : Except Temporal.Workflow.Machine.Terminal.Error Outcome)
    (detail : String) : IO Outcome :=
  match actual with
  | .ok outcome => pure outcome
  | .error error => fail s!"{detail}: {repr error}"

private def expectError
    (actual : Except Temporal.Workflow.Machine.Terminal.Error α)
    (expected : Temporal.Workflow.Machine.Terminal.Error)
    (detail : String) : IO Unit :=
  match actual with
  | .error error =>
      unless error == expected do
        fail s!"{detail}: expected {repr expected}, got {repr error}"
  | .ok _ => fail s!"{detail}: invalid terminal sequence was accepted"

private def event (id : Int64) (eventType : EventType) : Event := {
  event_id := id
  event_type := eventType
}

private def terminalIntent : LanguageFamily → Intent
  | .complete => .completeWorkflow {}
  | .fail => .failWorkflow {
      failure := some { «message» := "terminal failure" }
    }
  | .cancel => .cancelWorkflow {}
  | .continueAsNew => .continueAsNew {}

private def recordedTerminal
    (id workflowTaskCompletedEventId : Int64) : LanguageFamily → Event
  | .complete => {
      event id Temporal.Proto.eventWorkflowExecutionCompleted with
      attributes := some (.workflow_execution_completed_event_attributes {
        workflow_task_completed_event_id := workflowTaskCompletedEventId
      })
    }
  | .fail => {
      event id Temporal.Proto.eventWorkflowExecutionFailed with
      attributes := some (.workflow_execution_failed_event_attributes {
        workflow_task_completed_event_id := workflowTaskCompletedEventId
      })
    }
  | .cancel => {
      event id Temporal.Proto.eventWorkflowExecutionCanceled with
      attributes := some (.workflow_execution_canceled_event_attributes {
        workflow_task_completed_event_id := workflowTaskCompletedEventId
      })
    }
  | .continueAsNew => {
      event id Temporal.Proto.eventWorkflowExecutionContinuedAsNew with
      attributes := some
        (.workflow_execution_continued_as_new_event_attributes {
        workflow_task_completed_event_id := workflowTaskCompletedEventId
      })
    }

private def abruptTerminal (id : Int64) : CloseFamily → Event
  | .timedOut => {
      event id Temporal.Proto.eventWorkflowExecutionTimedOut with
      attributes := some (.workflow_execution_timed_out_event_attributes {})
    }
  | .terminated => {
      event id Temporal.Proto.eventWorkflowExecutionTerminated with
      attributes := some (.workflow_execution_terminated_event_attributes {})
    }
  | _ =>
      { event id .EVENT_TYPE_UNSPECIFIED with worker_may_ignore := true }

private def languageFamilies : Array LanguageFamily := #[
  .complete, .fail, .cancel, .continueAsNew
]

private def nonterminal (timerId : String) : Intent :=
  .startTimer { timer_id := timerId }

private def testEveryLanguageTerminalFamily : IO Unit := do
  for family in languageFamilies do
    let outcome ← expectOk (replay #[
        nonterminal "before-close",
        terminalIntent family
      ] 41 #[
        event 50 Temporal.Proto.eventTimerFired,
        recordedTerminal 51 41 family
      ]) s!"valid {repr family} close was rejected"
    expect (outcome == .closed {
        family := family.closeFamily
        eventId := 51
      }) s!"{repr family} produced the wrong close evidence"

private def testEveryCrossFamilyPair : IO Unit := do
  for expected in languageFamilies do
    for actual in languageFamilies do
      unless expected == actual do
        expectError
          (replay #[terminalIntent expected] 41 #[
            recordedTerminal 51 41 actual
          ])
          (.terminalFamilyMismatch 51 0 expected.closeFamily
            actual.closeFamily)
          s!"{repr expected} matched recorded {repr actual}"

private def testTerminalCommandOrder : IO Unit := do
  expectError
    (prepare #[terminalIntent .complete, nonterminal "too-late"])
    (.commandAfterTerminal 0 1)
    "a command followed a terminal command"
  expectError
    (prepare #[terminalIntent .complete, terminalIntent .fail])
    (.duplicateTerminalIntent 0 1)
    "two terminal intents were accepted"

  let outcome ← expectOk (replay #[
      nonterminal "one",
      nonterminal "two"
    ] 41 #[]) "an open Workflow with nonterminal commands was rejected"
  expect (outcome == .open) "an open Workflow was reported closed"

  expectError
    (replay #[terminalIntent .cancel] 41 #[])
    (.missingRecordedTerminal 0 .canceled)
    "a terminal intent without its recorded event was accepted"

  expectError
    (replay #[] 41 #[recordedTerminal 51 41 .continueAsNew])
    (.unexpectedRecordedTerminal 51 .continuedAsNew)
    "a language close event without its command was accepted"

  expectError
    (replay #[terminalIntent .complete] 41 #[
      recordedTerminal 51 41 .complete,
      recordedTerminal 52 41 .complete
    ])
    (.duplicateRecordedTerminal 51 52)
    "two recorded terminal events were accepted"

private def testEveryWorkflowTaskReference : IO Unit := do
  for family in languageFamilies do
    expectError
      (replay #[terminalIntent family] 41 #[
        recordedTerminal 51 99 family
      ])
      (.workflowTaskCompletionMismatch 51 0 41 99)
      s!"{repr family} accepted a foreign Workflow Task completion"

private def testAbruptExternalClose : IO Unit := do
  for family in #[CloseFamily.timedOut, CloseFamily.terminated] do
    let outcome ← expectOk (replay #[nonterminal "pending-work"] 41 #[
        abruptTerminal 51 family
      ]) s!"external {repr family} close required a language command"
    expect (outcome == .closed {
        family := family
        eventId := 51
      })
      s!"external {repr family} close produced the wrong evidence"

  expectError
    (replay #[terminalIntent .complete] 41 #[
      abruptTerminal 51 .timedOut
    ])
    (.terminalFamilyMismatch 51 0 .completed .timedOut)
    "timeout consumed a language completion intent"
  expectError
    (replay #[terminalIntent .fail] 41 #[
      abruptTerminal 51 .terminated
    ])
    (.terminalFamilyMismatch 51 0 .failed .terminated)
    "termination consumed a language failure intent"

private def testExactRecordedEnvelope : IO Unit := do
  expectError
    (replay #[terminalIntent .complete] 41 #[
      event 51 Temporal.Proto.eventWorkflowExecutionCompleted
    ])
    (.malformedRecordedTerminal 51 .completed)
    "a completion without completion attributes was accepted"

  let wrongAttributes := {
    recordedTerminal 51 41 .complete with
    attributes := some (.workflow_execution_failed_event_attributes {
      workflow_task_completed_event_id := 41
    })
  }
  expectError
    (replay #[terminalIntent .complete] 41 #[wrongAttributes])
    (.malformedRecordedTerminal 51 .completed)
    "terminal attributes from another event family were accepted"

def run : IO Unit := do
  testEveryLanguageTerminalFamily
  testEveryCrossFamilyPair
  testTerminalCommandOrder
  testEveryWorkflowTaskReference
  testAbruptExternalClose
  testExactRecordedEnvelope
  IO.println "Temporal terminal Workflow machine tests passed"

end Temporal.Test.TerminalMachine

def main : IO Unit :=
  Temporal.Test.TerminalMachine.run
