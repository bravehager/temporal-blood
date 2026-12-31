"""Puts the largest kinds of history event in a box, in the Blood code that
bproto wrote (folders as arguments, changed in place).

An event has room for its largest kind, whatever it is (finding 8 in
docs/BLOOD_BUGS.md). That is the start of a workflow, which a history has once.
With these four in a box, an event takes 1.2 KB instead of 3.4, and a simulation
is a sixth faster. The next largest is an activity's schedule, with 744 bytes,
which is too common for a box. Remove this step once bproto can do it.

Run it after split_oneof_readers.py, whose code it changes. It changes nothing
on the wire, and stops if the code isn't what it expects.
"""
import re
import sys
from pathlib import Path

KINDS = [f"{kind}EventAttributes" for kind in (
    "WorkflowExecutionStarted", "StartChildWorkflowExecutionInitiated",
    "WorkflowExecutionContinuedAsNew", "WorkflowExecutionUpdateRejected",
)]


def box(code: str) -> str:
    def replace(pattern: str, by) -> None:
        nonlocal code
        code, count = re.subn(pattern, by, code, flags=re.M)
        if count != 1:
            raise ValueError(f"expected one place for {pattern}, not {count}")

    for kind in KINDS:
        arm = rf"\.Some\(\.{kind}"
        # The case itself, its length, its writer, and its reader.
        replace(rf"^    {kind}\({kind}\),$", f"    {kind}(std.Box<{kind}>),")
        replace(rf"({arm}\(v\)\) => \{{ let _s = {kind}\.encoded_len\()v\)", r"\1v.view())")
        replace(rf"({arm}\(v\)\) => \{{\n.*{kind}\.encoded_len\()v(\)\)\n.*{kind}\.write\()v,", r"\1v.view()\2v.view(),")
        replace(rf"(is {arm}\(same\)\) \{{ )same \}}", r"\1std.Box.into_inner(move same) }")
        replace(rf"(= {arm}\()({kind}\.(?:Merger\.finish\(open\.pop\(\)\)|merge_reader\(move base, mut sub, data\)\?))\)\)", r"\1std.Box.new(\2)))")
    return code


def main() -> None:
    files = [f for a in sys.argv[1:] for f in sorted(Path(a).rglob("temporal/api/history/v1/message.pb.blood"))]
    if len(files) != 1:
        sys.exit(f"box_large_events: expected one file with history events, not {len(files)}")
    try:
        files[0].write_text(box(files[0].read_text()))
    except ValueError as e:
        sys.exit(f"box_large_events: {files[0]}: {e}")


main()
