module

public import Temporal.Telemetry
public import Std.Sync.Mutex

public section

/-!
# Prometheus telemetry exporter

This module converts the SDK's failure-isolated structured telemetry stream
into bounded-cardinality Prometheus counters. It implements the pull-model
collector boundary only: embedders expose `Exporter.render` through their HTTP
stack, so the SDK does not acquire a hidden listener or shutdown obligation.
-/

namespace Temporal.Telemetry.Prometheus

open Temporal.Telemetry

private structure Counts where
  started : Nat := 0
  succeeded : Nat := 0
  failed : Nat := 0
deriving BEq, Inhabited, Repr

private structure Sample where
  operation : Operation
  counts : Counts := {}
deriving BEq, Repr

private structure State where
  samples : Array Sample := #[]

private def updateCounts (counts : Counts) (event : Event) : Counts :=
  match event.phase, event.outcome with
  | .started, none => { counts with started := counts.started + 1 }
  | .completed, some .succeeded =>
      { counts with succeeded := counts.succeeded + 1 }
  | .completed, some .failed =>
      { counts with failed := counts.failed + 1 }
  | _, _ => counts

private def State.observe (state : State) (event : Event) : State :=
  if state.samples.any (fun sample => sample.operation == event.operation) then
    { samples := state.samples.map fun sample =>
        if sample.operation == event.operation then
          { sample with counts := updateCounts sample.counts event }
        else sample }
  else
    { samples := state.samples.push {
        operation := event.operation
        counts := updateCounts {} event
      } }

private def escapeLabel (value : String) : String :=
  String.join <| value.toList.map fun character => match character with
  | '\\' => "\\\\"
  | '"' => "\\\""
  | '\n' => "\\n"
  | character => character.toString

private def shortOperationName [Repr α] (operation : α) : String :=
  ((reprStr operation).splitOn ".").reverse.head?.getD (reprStr operation)

private def operationLabels : Operation → String
  | .client operation =>
      s!"scope=\"client\",operation=\"{escapeLabel (shortOperationName operation)}\""
  | .worker operation =>
      s!"scope=\"worker\",operation=\"{escapeLabel (shortOperationName operation)}\""

private def renderStarted (sample : Sample) : String :=
  "temporal_sdk_operations_started_total{" ++
    operationLabels sample.operation ++ "} " ++
    toString sample.counts.started ++ "\n"

private def renderCompleted
    (sample : Sample) (outcome : String) (count : Nat) : String :=
  "temporal_sdk_operations_completed_total{" ++
    operationLabels sample.operation ++ ",outcome=\"" ++ outcome ++ "\"} " ++
    toString count ++ "\n"

private def State.render (state : State) : String :=
  let header :=
    "# HELP temporal_sdk_operations_started_total SDK operations started.\n" ++
    "# TYPE temporal_sdk_operations_started_total counter\n" ++
    "# HELP temporal_sdk_operations_completed_total SDK operations completed.\n" ++
    "# TYPE temporal_sdk_operations_completed_total counter\n"
  state.samples.foldl (fun output sample =>
    output ++ renderStarted sample ++
      renderCompleted sample "succeeded" sample.counts.succeeded ++
      renderCompleted sample "failed" sample.counts.failed) header

/-- Concurrency-safe in-process Prometheus collector. -/
structure Exporter where
  private state : Std.Mutex State

/-- Allocate an empty exporter. -/
def Exporter.create : IO Exporter := do
  pure { state := ← Std.Mutex.new {} }

/-- Failure-isolated SDK telemetry sink backed by this exporter. -/
def Exporter.sink (exporter : Exporter) : Sink := {
  emit := fun event => exporter.state.atomically do
    modify (fun state => state.observe event)
}

/-- Render a consistent Prometheus 0.0.4 text snapshot. -/
def Exporter.render (exporter : Exporter) : IO String :=
  exporter.state.atomically do pure (State.render (← get))

end Temporal.Telemetry.Prometheus
