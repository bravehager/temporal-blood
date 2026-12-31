#!/bin/sh
# Checks what the compiler has to refuse: workflow code that reaches the real
# clock or real randomness, and calls with the wrong arguments. Adds code that
# tries to a copy of this repository.
#
# usage: tools/check-refusals.sh
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# What is in the working tree, without what Git ignores.
cd "$root"
git ls-files -z --cached --others --exclude-standard | tar --null --ignore-failed-read -T - -cf - | tar -xf - -C "$work"
cd "$work"
blood check

cat > tests/refused.blood <<'BLOOD'
namespace temporal.refused

@derive(temporal.WorkflowFunction)
pub fn allowed(_: temporal.NoValue) -> str needs { temporal.Workflow } fails { temporal.Suspend } { "${temporal.Workflow.now().ns} ${temporal.Workflow.uuid4()}" }
@derive(temporal.WorkflowFunction)
pub fn reads_clock(_: temporal.NoValue) -> str needs { temporal.Workflow } fails { temporal.Suspend } { "${std.sys.Clock.wall().ns}" }
@derive(temporal.WorkflowFunction)
pub fn draws_bytes(_: temporal.NoValue) -> u64 needs { temporal.Workflow } fails { temporal.Suspend } { (std.sys.Random.bytes(8) ?? []).len() }
@derive(temporal.WorkflowFunction)
pub fn makes_uuid(_: temporal.NoValue) -> bool needs { temporal.Workflow } fails { temporal.Suspend } { (try std.Uuid.v4()).is_ok() }
/// Saying that it needs the clock doesn't help.
@derive(temporal.WorkflowFunction)
pub fn asks_for_clock(_: temporal.NoValue) -> str needs { temporal.Workflow, std.sys.Clock } fails { temporal.Suspend } { "${std.sys.Clock.wall().ns}" }
/// Nor does providing it.
@derive(temporal.WorkflowFunction)
pub fn provides_clock(_: temporal.NoValue) -> str needs { temporal.Workflow } fails { temporal.Suspend } { provide { std.sys.Clock.Live } { "${std.sys.Clock.wall().ns}" } }
/// An interceptor is no way around it either.
pub layer temporal.Workflow.Late: temporal.Workflow needs { temporal.Workflow, std.sys.Clock } {
    fn now() -> std.time.Timestamp { std.sys.Clock.wall() }
    ..
}
@derive(temporal.WorkflowFunction)
pub fn has_late_layer(_: temporal.NoValue) -> str needs { temporal.Workflow } fails { temporal.Suspend } { provide { temporal.Workflow.Late } { "${temporal.Workflow.now().ns}" } }

@derive(temporal.WorkflowFunction)
pub fn ship(item: str, count: u64) -> str needs { temporal.Workflow } fails { temporal.Suspend } { "$count $item" }
const moved: temporal.Signal<ship.Workflow, (str, u64), temporal.Args2> = temporal.Signal { name: "moved" }
const unmarked: temporal.Signal<ship.Workflow, (str, u64)> = temporal.Signal { name: "moved" }
fn allowed_signal(h: temporal.WorkflowHandle<str, ship.Workflow>) needs { temporal.Client } fails { temporal.Error } { h.signal(moved, ("tea", 3))? }
fn sends_one(h: temporal.WorkflowHandle<str, ship.Workflow>) needs { temporal.Client } fails { temporal.Error } { h.signal(moved, "tea")? }
fn sends_other_type(h: temporal.WorkflowHandle<str, ship.Workflow>) needs { temporal.Client } fails { temporal.Error } { h.signal(moved, ("tea", "3"))? }
fn sends_unmarked(h: temporal.WorkflowHandle<str, ship.Workflow>) needs { temporal.Client } fails { temporal.Error } { h.signal(unmarked, ("tea", 3))? }
fn starts_with_one() needs { temporal.Client } fails { temporal.Error } { let _ = temporal.Client.start_workflow(ship_workflow, "tea", id: "s", task_queue: "q")? }
@derive(temporal.WorkflowFunction)
pub fn takes_seven(a: str, b: str, c: str, d: str, e: str, f: str, g: str) -> str needs { temporal.Workflow } fails { temporal.Suspend } { a.clone() }
@derive(temporal.DynamicWorkflow)
pub fn anything(args: Vec<temporal.Payload>) -> temporal.Payload needs { temporal.Workflow } fails { temporal.Suspend } { args[0].clone() }
fn starts_dynamic() needs { temporal.Client } fails { temporal.Error } { let _ = temporal.Client.start_workflow(anything_workflow, [], id: "s", task_queue: "q")? }
fn registers_as_named() { let _ = temporal.Worker.new("q").register_workflow(anything_workflow) }
@derive(temporal.DynamicWorkflow)
pub fn takes_text(name: str) -> temporal.Payload needs { temporal.Workflow } fails { temporal.Suspend } { temporal.text(name) }
@derive(temporal.DynamicWorkflow)
pub fn gives_text(args: Vec<temporal.Payload>) -> str needs { temporal.Workflow } fails { temporal.Suspend } { "" }
BLOOD

if said=$(blood check --all-errors 2>&1); then
  echo "check-refusals: the compiler accepted what it has to refuse" >&2
  exit 1
fi
failed=
expect() { refused "$1" service_wiring "$2"; }
refused() {
  echo "$said" | grep "rejected $2" | grep -F "$3" | grep -qF "temporal.refused.$1" || { echo "check-refusals: $1 wasn't refused over $3" >&2; failed=1; }
}
expect reads_clock std.sys.Clock
expect draws_bytes std.sys.Random
expect makes_uuid std.sys.Random
expect asks_for_clock std.sys.Clock
expect provides_clock std.sys.Clock.Live
expect has_late_layer temporal.Workflow.Late
refused sends_one type_mismatch 'expected `(str, u64)`, found `str`'
refused sends_other_type type_mismatch 'expected `(str, u64)`, found `(str, str)`'
refused sends_unmarked trait_impl 'no impl of `std.Json` for `(str, u64)`'
refused starts_with_one type_mismatch 'expected `(str, u64)`, found `str`'
refused starts_dynamic type_mismatch temporal.DynamicWorkflowDef
refused registers_as_named trait_impl temporal.DynamicWorkflowDef
for why in 'takes_seven: it takes at most six arguments; pass more values as a struct' \
  'takes_text: a dynamic workflow takes and returns what any workflow might' 'gives_text: a dynamic workflow takes and returns what any workflow might'; do
  echo "$said" | grep -qF "$why" || { echo "check-refusals: nothing was refused with $why" >&2; failed=1; }
done
if echo "$said" | grep -qF temporal.refused.allowed; then echo "check-refusals: allowed was refused" >&2; failed=1; fi
[ -z "$failed" ] || { echo "$said"; exit 1; }
