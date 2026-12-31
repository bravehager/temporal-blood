#!/bin/sh
# Regenerates the Blood code for the vendored protos in proto/ (see
# proto/VERSION). Each package may only declare its own namespace, so it goes
# to three: google.protobuf to pkg/google/protobuf, temporal.api to pkg/temporal/api, and
# temporal.server.api to pkg/temporal/server/api, each in gen/.
#
# bproto doesn't support proto2 or `extend`, which Temporal uses only for
# annotations (HTTP routes, Nexus and protometa options). They don't affect the
# wire format, so we strip them into a build copy and generate from that.
#
# What bproto writes then goes through split_oneof_readers.py, which works around
# a bug that makes reading a history slow, and box_large_events.py, which makes an
# event a third as large.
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

mode=${1:-generate}
out=${OUT:-$root/pkg}
# To check, the code is made anew and compared.
[ "$mode" = generate ] || out="$stage/pkg"
# generate PACKAGE DIR: the code for the protos in DIR, in PACKAGE/gen.
generate() {
  mkdir -p "$out/$1/gen"
  # shellcheck disable=SC2046
  "$bproto" generate --grpc --proto-path "$stage" --out "$out/$1/gen" $(cd "$stage" && find "$2" -name '*.proto' | sort)
}
generate google/protobuf google/protobuf
generate temporal/api temporal/api
generate temporal/server/api temporal/server
# check_code: fails if the code we have is stale, and shows how.
check_code() {
  stale=0
  for package in google/protobuf temporal/api temporal/server/api; do
    diff -r --exclude temporal.desc "$out/$package/gen" "$root/pkg/$package/gen" >&2 || { echo "gen-protos: pkg/$package/gen is stale; run tools/gen-protos.sh" >&2; stale=1; }
  done
  return "$stale"
}
# If bproto's code can't be changed so any more, the difference says why.
{ python3 -I "$root/tools/split_oneof_readers.py" "$out/google/protobuf/gen" "$out/temporal/api/gen" "$out/temporal/server/api/gen" && python3 -I "$root/tools/box_large_events.py" "$out/temporal/api/gen"; } || { [ "$mode" != check ] || check_code || true; exit 1; }
[ "$mode" != check ] || check_code

# The descriptor set: every message's field names and types, so tests can
# print any message with its field names (tests/schema.blood).
desc="$root/pkg/temporal/api/gen/temporal.desc"
files=$(cd "$stage" && find google/protobuf temporal/api temporal/server -name '*.proto' | sort)
# shellcheck disable=SC2086
"$bproto" export --out "$stage/export" --proto-path "$stage" --descriptor-out "$stage/temporal.desc" $files
if [ "$mode" = check ]; then
  cmp -s "$stage/temporal.desc" "$desc" || { echo "gen-protos: $desc is stale; run tools/gen-protos.sh" >&2; exit 1; }
else
  cp "$stage/temporal.desc" "$desc"
fi
