"""Gives each arm of a oneof's reader a function of its own, in the Blood code
that bproto wrote (files or folders as arguments, changed in place).

This works around a bug in Blood 0.0.26: a function clears room for every arm
of a `match` that moves a payload out of a field, whichever arm runs (finding 4
in docs/BLOOD_BUGS.md). The reader of a HistoryEvent, with 60 kinds of
attributes, cleared 182 KB for each event. Remove this step once Blood has the
fix.

It changes no meaning, and stops if bproto's code isn't what it expects.
"""
import re
import sys
from pathlib import Path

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
            \},
"""
)
# A message that contains itself is in a box, so moving it out is cheap.
BOXED = re.compile(r"match move out\.[\w#]+ \{\n\s+\.Some\(\.[\w#]+\(base\)\) => \{\n\s+let inner = base\.take\(\)\n")
ANY = re.compile(r"\.Some\(\.[\w#]+\(base\)\) =>")
READER = re.compile(r"^pub fn (?P<message>[\w#]+)\.merge_reader\(.*?^\}\n", re.M | re.S)


def split(code: str) -> tuple[str, int]:
    done = 0

    def split_reader(reader: re.Match) -> str:
        nonlocal done
        message = reader["message"]
        functions = []

        def split_arm(arm: re.Match) -> str:
            number, field, case, kind = arm["number"], arm["field"], arm["case"], arm["type"]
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
            }},
"""

        code = ARM.sub(split_arm, reader[0])
        done += len(functions)
        return code + "".join(functions)

    found = len(ANY.findall(code))
    boxed = len(BOXED.findall(code))
    code = READER.sub(split_reader, code)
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
