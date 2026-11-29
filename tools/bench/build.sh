#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
output=$(realpath -m -- "$1")
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

source "$root/tools/stage-consumer.sh"
stage_consumer "$root" bench "$scratch"
cd -- "$scratch"
hirsel build . --locked --release --set build.root_limit=268435456 --grant Clock --grant Stdout -o "$output"
