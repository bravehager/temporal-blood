#!/bin/sh
# Runs the pinned Temporal dev server (CLI v1.11.0, server v1.33.0; see
# docs/DESIGN.md) on 127.0.0.1:7233, in memory and without the web UI.
# The first run downloads the CLI from its GitHub release into build/ and
# checks it against the release's SHA-256. The live tests
# (tests/live_tests.blood, samples/) talk to this server.
#
# Two settings are on that this version has off by default: the namespace says
# that it has commands for workers, and the server sends them
# (tests/worker_commands_live_tests.blood).
#
# usage: tools/dev-server.sh [extra `temporal server start-dev` flags]
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
version=1.11.0
dir="$root/build/temporal-cli"
bin="$dir/temporal"

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) arch=darwin_arm64 sum=ee09e808724092234551f530452f578e26622813b69815bb6af202f3dd7f31c2 ;;
  Darwin-x86_64) arch=darwin_amd64 sum=37104a50e2bfac436ae0f618720e351639e968f1dc961050a4bcf80ed3e562d4 ;;
  Linux-aarch64 | Linux-arm64) arch=linux_arm64 sum=5d95ec183531597b140f330c6b0ad8be711936fec8e83cc0b4334f4a454f7bd3 ;;
  Linux-x86_64) arch=linux_amd64 sum=aa4f18975ef08c367052549568e06f94038a6c3755c4581fa1556f5eb62fa24f ;;
  *) echo "dev-server: no pinned CLI build for $(uname -s)-$(uname -m)" >&2; exit 2 ;;
esac

if [ ! -x "$bin" ]; then
  tarball="temporal_cli_${version}_${arch}.tar.gz"
  dl="$dir/dl"
  mkdir -p "$dl"
  curl -sSLf -o "$dl/$tarball" "https://github.com/temporalio/cli/releases/download/v$version/$tarball"
  if command -v sha256sum >/dev/null; then got=$(sha256sum "$dl/$tarball"); else got=$(shasum -a 256 "$dl/$tarball"); fi
  [ "${got%% *}" = "$sum" ] || { echo "dev-server: checksum mismatch for $tarball" >&2; exit 1; }
  tar -xzf "$dl/$tarball" -C "$dir" temporal
fi

exec "$bin" server start-dev --headless --ip 127.0.0.1 --port 7233 --log-level warn \
  --dynamic-config-value frontend.WorkerCommandsEnabled=true \
  --dynamic-config-value system.enableCancelActivityWorkerCommand=true "$@"
