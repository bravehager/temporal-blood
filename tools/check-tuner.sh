#!/bin/sh
# Checks that a worker with a tuner sees what a container has left, with real
# containers and a program of its own (tests/tuner_load.blood):
#
# - With all processors busy it never seems to have room, though Linux gives a
#   container its time in bursts. With less than one processor, and with two.
# - What it uses is measured against the container's limits.
#
# Uses the docker on PATH, or the program that DOCKER names.
set -eu
cd "$(dirname -- "$0")/.."
docker=${DOCKER:-docker}
image=ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
blood build temporal.tests.tuner_load.main -o "$work/tuner_load"
for cpus in 0.5 0.25 2; do
  echo "== $cpus processors and 256 MB"
  "$docker" run --rm --cpus "$cpus" --memory 256m -v "$work/tuner_load:/tuner_load:ro" "$image" /tuner_load watch
done
