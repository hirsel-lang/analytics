#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
out=$(realpath -- "$1")
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

source "$root/tools/stage-consumer.sh"
stage_consumer "$root" interop "$scratch"
cd -- "$scratch"
hirsel build . --locked --set build.root_limit=268435456 --dir "$out" --grant Clock -o emit
./emit
