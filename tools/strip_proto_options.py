"""Strips annotation-only constructs from a .proto file (stdin -> stdout).

Removes imports of annotation protos and `option (custom.ext) = ...;`
statements, including brace-delimited values. Plain `option foo = ...;`
statements (go_package and so on) are kept. Line count is preserved so
diagnostics still point at the vendored file.
"""
import re
import sys

ANNOTATION_IMPORTS = re.compile(
    r'^\s*import\s+"(google/api/annotations\.proto|nexusannotations/[^"]+|temporal/api/protometa/[^"]+|google/protobuf/descriptor\.proto)";'
)


def strip(text: str) -> str:
    out = []
    i = 0
    n = len(text)
    while i < n:
        m = re.compile(r'option\s*\(').match(text, i)
        if m and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == '_')):
            # Skip to the terminating ';' at brace depth 0, keeping newlines.
            depth = 0
            j = m.end()
            in_str = False
            while j < n:
                c = text[j]
                if in_str:
                    if c == '\\':
                        j += 1
                    elif c == '"':
                        in_str = False
                elif c == '"':
                    in_str = True
                elif c == '{':
                    depth += 1
                elif c == '}':
                    depth -= 1
                elif c == ';' and depth == 0:
                    break
                j += 1
            out.append('\n' * text.count('\n', i, j + 1))
            i = j + 1
            continue
        out.append(text[i])
        i += 1
    lines = ''.join(out).split('\n')
    return '\n'.join('' if ANNOTATION_IMPORTS.match(l) else l for l in lines)


sys.stdout.write(strip(sys.stdin.read()))
