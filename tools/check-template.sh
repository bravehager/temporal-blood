#!/bin/sh
# Checks that a project outside this workspace can use these packages: copies
# template/ to a new directory, where it fetches them with Git from a clone of
# HEAD, and checks, tests and builds it. If a Temporal server is on port 7233,
# it also runs the worker and the starter, which find it by name, and stops
# the worker with SIGTERM.
#
# usage: tools/check-template.sh
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
work=$(mktemp -d)
worker=
trap '[ -z "$worker" ] || kill "$worker" 2>/dev/null || true; rm -rf "$work"' EXIT

git init -q --bare "$work/temporal-blood.git"
git -C "$work/temporal-blood.git" fetch -q --depth 1 "file://$root" HEAD:refs/heads/main
mkdir "$work/hello"
cp "$root"/template/*.blood "$work/hello"
cd "$work/hello"
sed "s|https://github.com/bravehager/temporal-blood|file://$work/temporal-blood.git|" "$root/template/package.blood" > package.blood

export BLOOD_PKG_ALLOW_LOCAL=1 BLOOD_PKG_CACHE="${BLOOD_PKG_CACHE:-$work/cache}"
blood pkg lock
blood check
blood lint
blood test
blood build hello.worker.main -o worker
blood build hello.starter.main -o starter

if ! nc -z 127.0.0.1 7233; then
  echo "check-template: no Temporal server on 127.0.0.1:7233, so the worker and the starter were not run" >&2
  exit 0
fi
export TEMPORAL_ADDRESS=localhost:7233
./worker &
worker=$!
said=$(timeout 60 ./starter 2>&1)
echo "$said"
[ "$said" = "Hello Temporal!" ]
kill "$worker"
status=0; wait "$worker" || status=$?
worker=
echo "the worker ended with status $status"
[ "$status" = 0 ]
