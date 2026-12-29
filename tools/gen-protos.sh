#!/bin/sh
# Regenerates the Blood code for the vendored protos in proto/ (see
# proto/VERSION), plus our own schema/ (what Store.Sqlite writes that Temporal
# has no record for). Each package may only declare its own namespace, so it
# goes to three: google.protobuf to pkg/protobuf, temporal.api to pkg/api, and
# temporal.server to pkg/server, each in gen/.
#
# bproto doesn't support proto2 or `extend`, which Temporal uses only for
# annotations (HTTP routes, Nexus and protometa options). They don't affect the
# wire format, so we strip them into a build copy and generate from that.
#
# bproto is Blood's protobuf compiler. The first run builds it from the Blood
# release this workspace pins, into build/. Set BPROTO to use another.
#
# usage: tools/gen-protos.sh [check]
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
version=$(sed -n 's/.*toolchain: "\(.*\)".*/\1/p' "$root/workspace.blood")
bproto=${BPROTO:-$root/build/bproto-$version}
if [ ! -x "$bproto" ]; then
  [ -z "${BPROTO:-}" ] || { echo "gen-protos: BPROTO is not a program: $BPROTO" >&2; exit 2; }
  src="$root/build/blood-$version"
  rm -rf "$src"
  git -c advice.detachedHead=false clone -q --depth 1 --branch "v$version" https://github.com/anomalyco/blood "$src"
  (cd "$src" && blood build bproto.main -o "$bproto")
  rm -rf "$src"
fi

stage="$root/build/proto"
rm -rf "$stage"
mkdir -p "$stage"
(cd "$root/proto" && find temporal/api temporal/server google/protobuf -name '*.proto' ! -path 'temporal/api/protometa/*' ! -name descriptor.proto) |
while IFS= read -r f; do
  mkdir -p "$stage/$(dirname "$f")"
  python3 -I "$root/tools/strip_proto_options.py" < "$root/proto/$f" > "$stage/$f"
done

(cd "$root/schema" && find . -name '*.proto') | while IFS= read -r f; do
  mkdir -p "$stage/$(dirname "$f")"
  cp "$root/schema/$f" "$stage/$f"
done

mode=${1:-generate}
# generate PACKAGE DIR: the code for the protos in DIR, in pkg/PACKAGE/gen.
generate() {
  # shellcheck disable=SC2046
  "$bproto" "$mode" --grpc --proto-path "$stage" --out "${OUT:-$root/pkg}/$1/gen" $(cd "$stage" && find "$2" -name '*.proto' | sort)
}
generate protobuf google/protobuf
generate api temporal/api
generate server temporal/server

# The descriptor set: every message's field names and types, so tests can
# print any message with its field names (tests/schema.blood).
desc="$root/pkg/api/gen/temporal.desc"
files=$(cd "$stage" && find google/protobuf temporal/api temporal/server -name '*.proto' | sort)
# shellcheck disable=SC2086
"$bproto" export --out "$stage/export" --proto-path "$stage" --descriptor-out "$stage/temporal.desc" $files
if [ "$mode" = check ]; then
  cmp -s "$stage/temporal.desc" "$desc" || { echo "gen-protos: $desc is stale; run tools/gen-protos.sh" >&2; exit 1; }
else
  cp "$stage/temporal.desc" "$desc"
fi
