#!/bin/sh
# Regenerates pkg/api/gen/ from the vendored protos in proto/ (see proto/VERSION)
# plus our own schema/ (the persistence record for Store.Sqlite).
#
# bproto doesn't support proto2 or `extend`, which Temporal uses only for
# annotations (HTTP routes, Nexus and protometa options). They don't affect the
# wire format, so we strip them into a build copy and generate from that.
#
# usage: tools/gen-protos.sh [check]
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
bproto=${BPROTO:-$HOME/src/github.com/anomalyco/blood/target/bproto}
[ -x "$bproto" ] || { echo "gen-protos: build bproto first (blood build bproto.main -o target/bproto in the Blood repo), or set BPROTO" >&2; exit 2; }

stage="$root/build/proto"
rm -rf "$stage"
mkdir -p "$stage"
(cd "$root/proto" && find temporal/api google/protobuf -name '*.proto' ! -path 'temporal/api/protometa/*' ! -name descriptor.proto) |
while IFS= read -r f; do
  mkdir -p "$stage/$(dirname "$f")"
  python3 -I "$root/tools/strip_proto_options.py" < "$root/proto/$f" > "$stage/$f"
done

(cd "$root/schema" && find . -name '*.proto') | while IFS= read -r f; do
  mkdir -p "$stage/$(dirname "$f")"
  cp "$root/schema/$f" "$stage/$f"
done

files=$(cd "$stage" && find temporal/api temporal/persistence google/protobuf -name '*.proto' | sort)
mode=${1:-generate}
# shellcheck disable=SC2086
"$bproto" "$mode" --grpc --proto-path "$stage" --out "${OUT:-$root/pkg/api/gen}" $files

# The descriptor set: every message's field names and types, so tests can
# print any message with its field names (pkg/testing/schema.blood).
desc="$root/pkg/api/gen/temporal.desc"
# shellcheck disable=SC2086
"$bproto" export --out "$stage/export" --proto-path "$stage" --descriptor-out "$stage/temporal.desc" $files
if [ "$mode" = check ]; then
  cmp -s "$stage/temporal.desc" "$desc" || { echo "gen-protos: $desc is stale; run tools/gen-protos.sh" >&2; exit 1; }
else
  cp "$stage/temporal.desc" "$desc"
fi
