#!/bin/sh
# Checks that workflow code can't reach the real clock or real randomness: adds
# workflows that try to a copy of this repository, and expects the compiler to
# refuse each of them.
#
# usage: tools/check-determinism.sh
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
BLOOD

if said=$(blood check --all-errors 2>&1); then
  echo "check-determinism: the compiler accepted workflows that aren't deterministic" >&2
  exit 1
fi
failed=
expect() {
  echo "$said" | grep 'rejected service_wiring' | grep -F "$2" | grep -qF "temporal.refused.$1" || { echo "check-determinism: $1 wasn't refused over $2" >&2; failed=1; }
}
expect reads_clock std.sys.Clock
expect draws_bytes std.sys.Random
expect makes_uuid std.sys.Random
expect asks_for_clock std.sys.Clock
expect provides_clock std.sys.Clock.Live
expect has_late_layer temporal.Workflow.Late
if echo "$said" | grep -qF temporal.refused.allowed; then echo "check-determinism: allowed was refused" >&2; failed=1; fi
[ -z "$failed" ] || { echo "$said"; exit 1; }
