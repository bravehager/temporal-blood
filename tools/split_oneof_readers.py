"""Gives each arm of a oneof's reader a function of its own, in the Blood code
that bproto wrote (files or folders as arguments, changed in place).

This works around a bug in Blood: a function clears room for every arm of a
`match` that moves a payload out of a field, whichever arm runs (finding 4 in
docs/BLOOD_BUGS.md). The reader of a HistoryEvent, with 60 kinds of attributes,
cleared 182 KB for each event. Remove this step once Blood has the fix.

A message that has a map somewhere in it is read by its `Merger`, which stays
open in `s_<number>` until the reader ends. `finish` closes it.

It changes no meaning, and stops if bproto's code isn't what it expects.
"""
import re
import sys
from pathlib import Path

RESETS = r"(?P<resets>(?: +merger\.s_\d+ = std\.buf\.new\(\)\n)*)"
ARM = re.compile(
    r"""            (?P<number>\d+) if f\.wire\(\) is \.LengthDelimited => \{
                let sub = r\.child\(data, f\)\?
                match out\.(?P<field>[\w#]+) \{
                    \.Some\(\.(?P<case>[\w#]+)\(base\)\) => \{
                        let merged = (?P<type>[\w.#]+)\.merge_reader\(move base, mut sub, data\)\?
                        out\.(?P=field) = \.Some\(\.(?P=case)\(merged\)\)
                    \},
                    _ => \{
                        let fresh = (?P=type) \{\}
                        let merged = (?P=type)\.merge_reader\(move fresh, mut sub, data\)\?
                        out\.(?P=field) = \.Some\(\.(?P=case)\(merged\)\)
                    \},
                \}
""" + RESETS + r"""            \},
"""
)
# The same for a message that has a map somewhere in it.
MERGER_ARM = re.compile(
    r"""            (?P<number>\d+) if f\.wire\(\) is \.LengthDelimited => \{
                let sub = r\.child\(data, f\)\?
                let _c = if merger\.s_(?P=number)\.len\(\) != 0 \{
                    merger\.s_(?P=number)\.pop\(\)
                \} else \{
""" + RESETS + r"""                    let _m = if out\.(?P<field>[\w#]+)\.take\(\) is \.Some\(\.(?P<case>[\w#]+)\(_p\)\) \{
                        _p
                    \} else \{ (?P<type>[\w.#]+) \{\} \}
                    (?P=type)\.Merger\.new\(move _m\)
                \}
                let _m = (?P=type)\.Merger\.merge_reader\(
                    move _c, mut sub, data,
                \)\?
                merger\.s_(?P=number)\.reserve\(1\)
                merger\.s_(?P=number)\.push\(move _m\)
            \},
"""
)
FINISH_ARM = re.compile(
    r"""    if merger\.s_(?P<number>\d+)\.len\(\) != 0 \{
        let _c = merger\.s_(?P=number)\.pop\(\)
        let _v = (?P<type>[\w.#]+)\.Merger\.finish\(move _c\)
        merger\.value\.(?P<field>[\w#]+) = \.Some\(\.(?P<case>[\w#]+)\(move _v\)\)
    \}
"""
)
# A message that contains itself is in a box, so moving it out is cheap.
BOXED = re.compile(r"match move out\.[\w#]+ \{\n\s+\.Some\(\.[\w#]+\(base\)\) => \{\n\s+let inner = base\.take\(\)\n")
# Every arm that takes a payload out of a oneof, or puts one back at the end.
ANY = re.compile(r"\.Some\(\.[\w#]+\((?:base|_p)\)\) (?:=>|\{)|= \.Some\(\.[\w#]+\(move _v\)\)")
FUNCTION = re.compile(r"^pub fn (?P<message>[\w#]+)\.(?:Merger\.)?(?:merge_reader|finish)\(.*?^\}\n", re.M | re.S)


def split(code: str) -> tuple[str, int]:
    done = 0

    def split_function(function: re.Match) -> str:
        nonlocal done
        message = function["message"]
        functions = []

        def split_arm(arm: re.Match) -> str:
            number, field, case, kind, resets = arm.group("number", "field", "case", "type", "resets")
            functions.append(f"""
@inline(never)
priv fn {message}.merge_field_{number}(mut out: {message}, mut sub: proto.Reader, data: [u8]) fails {{ proto.Error }} {{
    let was = std.mem.replace(mut out.{field}, .None)
    let base = if move was is .Some(.{case}(same)) {{ same }} else {{ {kind} {{}} }}
    out.{field} = .Some(.{case}({kind}.merge_reader(move base, mut sub, data)?))
}}
""")
            return f"""            {number} if f.wire() is .LengthDelimited => {{
                let sub = r.child(data, f)?
                out.merge_field_{number}(mut sub, data)?
{resets}            }},
"""

        def split_merger_arm(arm: re.Match) -> str:
            number, field, case, kind, resets = arm.group("number", "field", "case", "type", "resets")
            functions.append(f"""
@inline(never)
priv fn {message}.merge_field_{number}(mut out: {message}, mut open: buf<{kind}.Merger>, mut sub: proto.Reader, data: [u8]) fails {{ proto.Error }} {{
    let started = if open.len() != 0 {{ open.pop() }} else {{
        let was = std.mem.replace(mut out.{field}, .None)
        let base = if move was is .Some(.{case}(same)) {{ same }} else {{ {kind} {{}} }}
        {kind}.Merger.new(move base)
    }}
    let merged = {kind}.Merger.merge_reader(move started, mut sub, data)?
    open.reserve(1)
    open.push(move merged)
}}
""")
            before = f"                if merger.s_{number}.len() == 0 {{\n{resets}                }}\n" if resets else ""
            return f"""            {number} if f.wire() is .LengthDelimited => {{
                let sub = r.child(data, f)?
{before}                out.merge_field_{number}(mut merger.s_{number}, mut sub, data)?
            }},
"""

        def split_finish(arm: re.Match) -> str:
            number, field, case, kind = arm.group("number", "field", "case", "type")
            functions.append(f"""
@inline(never)
priv fn {message}.finish_field_{number}(mut out: {message}, mut open: buf<{kind}.Merger>) {{
    out.{field} = .Some(.{case}({kind}.Merger.finish(open.pop())))
}}
""")
            return f"    if merger.s_{number}.len() != 0 {{ merger.value.finish_field_{number}(mut merger.s_{number}) }}\n"

        code = function[0]
        for pattern, replacement in [(ARM, split_arm), (MERGER_ARM, split_merger_arm), (FINISH_ARM, split_finish)]:
            code = pattern.sub(replacement, code)
        done += len(functions)
        return code + "".join(functions)

    found = len(ANY.findall(code))
    boxed = len(BOXED.findall(code))
    code = FUNCTION.sub(split_function, code)
    if done + boxed != found:
        raise ValueError(f"{found} arms take a payload out of a oneof, but {done} are as expected, and {boxed} in a box")
    return code, done


def main() -> None:
    files = [f for a in sys.argv[1:] for f in (sorted(Path(a).rglob("*.pb.blood")) if Path(a).is_dir() else [Path(a)])]
    total = 0
    for file in files:
        try:
            code, done = split(file.read_text())
        except ValueError as e:
            sys.exit(f"split_oneof_readers: {file}: {e}")
        if done:
            file.write_text(code)
        total += done
    if total == 0:
        sys.exit("split_oneof_readers: found no oneof to split, so bproto's code has changed")


main()
