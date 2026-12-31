#!/usr/bin/env python3
"""Lists what users of `temporal`, `temporal.testing` and `temporal.runners` see, in public-names.txt.

With --check, changes nothing and fails if the list is out of date.
"""
import json, pathlib, subprocess, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
LIST = ROOT / "tools/public-names.txt"


def names(package):
    """What `package` declares without `priv`, which Blood takes for public."""
    command = ["blood", "map", package, "--all", "--json", "--limit", "100000"]
    items = json.loads(subprocess.run(command, cwd=ROOT, check=True, capture_output=True, text=True).stdout)
    return {
        i["name"] for i in items
        if i["kind"] not in ("impl", "test") and not i["file"].endswith("_tests.blood")
        and not i["sig"].startswith("priv ") and not i["name"].startswith(f"{package}.internal.")
    }


now = sorted(names("temporal") | names("temporal.testing") | names("temporal.runners"))
if "--check" not in sys.argv:
    LIST.write_text("\n".join(now) + "\n")
    sys.exit()
before = LIST.read_text().split()
for name in sorted(set(now) - set(before)):
    print(f"{name} is public and isn't listed: mark it `priv`, move it to `internal`, or list it")
for name in sorted(set(before) - set(now)):
    print(f"{name} is listed and isn't public")
if now != before:
    sys.exit("Is the change meant for users? Then run tools/public-names.py")
