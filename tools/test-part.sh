#!/bin/sh
# Runs one of the four parts of the everyday tests, as all of them together
# need about as much memory as a CI machine has. The first part is every member
# of the workspace but `tests`, and the others share the files of that, so that
# each new file is in one of them.
#
# usage: tools/test-part.sh 1|2|3|4 [extra `blood test` flags]
set -eu
cd "$(dirname -- "$0")/.."
part=$1
shift
case "$part" in
  1) files=$(sed -n 's/^ *members: \[\(.*\)\]$/\1/p' workspace.blood | tr -d '" ' | tr ',' '\n' | grep -v '^tests$' | sed 's,/\*$,,') ;;
  2 | 3 | 4) files=$(git ls-files 'tests/*.blood' | grep -v '/package\.blood$' | awk -v part="$part" 'NR % 3 == part - 2') ;;
  *) echo "test-part: there is no part $part" >&2; exit 2 ;;
esac
# shellcheck disable=SC2086
exec blood test $files --skip-tag live --skip-tag slow "$@"
