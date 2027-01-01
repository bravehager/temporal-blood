#!/bin/sh
# Builds harness/rust (Temporal's Rust SDK running our conformance scenarios)
# and runs it against the server on a port of this machine. It writes each
# scenario's final history to <dir>/<scenario>.pb and the RPCs behind it to
# <dir>/<scenario>.rpcs. See docs/TESTING.md.
#
# Everything runs in Docker. The crates and the build stay in the volumes
# temporal-blood-cargo and temporal-blood-target, so only the first build is
# slow. To remove all of it:
#   docker volume rm temporal-blood-cargo temporal-blood-target
#   docker image rm <the image below>
#
# usage: tools/rust-harness.sh <port> <suffix> <dir> [scenario...]
#        tools/rust-harness.sh replay <dir> <name>...
#                                        replays each history <dir>/<name>.pb
#        tools/rust-harness.sh nexus <port> <suffix> <dir>
#                                        runs the scenarios with Nexus operations,
#                                        and writes only their histories
#        tools/rust-harness.sh check     exits 0 if Docker can run it
#
# Uses the docker on PATH, or the program that DOCKER names.
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
image=rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a

docker=${DOCKER:-docker}
command -v "$docker" >/dev/null 2>&1 || { echo "rust-harness: no $docker; install Docker, or set DOCKER to its path" >&2; exit 69; }
"$docker" info >/dev/null 2>&1 || { echo "rust-harness: $docker can't reach a Docker daemon; is it running?" >&2; exit 69; }
[ "${1:-}" = check ] && exit 0
usage() { echo "usage: tools/rust-harness.sh <port> <suffix> <dir> [scenario...] | nexus <port> <suffix> <dir> | replay <dir> <name>..." >&2; exit 2; }
if [ "${1:-}" = replay ]; then
  [ $# -ge 3 ] || usage
  mode=replay dir=$2
  shift 2
elif [ "${1:-}" = nexus ]; then
  [ $# -eq 4 ] || usage
  mode=nexus port=$2 suffix=$3 dir=$4
else
  [ $# -ge 3 ] || usage
  mode=run port=$1 suffix=$2 dir=$3
  shift 3
  [ $# -gt 0 ] || set -- hello timer parallel signals retry race repeat exhausted \
    terminated task_failure bad_command long long_interval activity_timeouts locals TallyWorkflow
fi
mkdir -p "$dir"
dir=$(CDPATH='' cd -- "$dir" && pwd -P)

# The servers listen only on this machine's 127.0.0.1. On Linux a container
# reaches that by sharing the host's network: host.docker.internal is the
# bridge's address there. Elsewhere Docker runs in a VM, which forwards
# host.docker.internal to 127.0.0.1.
case $(uname -s) in
  Linux) host=127.0.0.1 network=--network=host ;;
  *) host=host.docker.internal network=--add-host=host.docker.internal:host-gateway ;;
esac
case $mode in
  replay) set -- replay /out "$@" ;;
  nexus) set -- nexus "http://$host:$port" "$suffix" /out ;;
  *) set -- "http://$host:$port" "$suffix" /out "$@" ;;
esac

exec "$docker" run --rm --init --name "temporal-blood-harness-$$" \
  "$network" \
  -v "$root/harness/rust:/src:ro" -v "$dir:/out" -w /src \
  -v temporal-blood-cargo:/usr/local/cargo/registry \
  -v temporal-blood-target:/target -e CARGO_TARGET_DIR=/target \
  "$image" timeout 900 sh -c '
    owner=$1; shift
    cargo build --quiet --locked && /target/debug/temporal-blood-harness "$@"; result=$?
    # On Linux what the container writes would belong to root.
    chown -R "$owner" /out; exit $result' \
  harness "$(id -u):$(id -g)" "$@"
