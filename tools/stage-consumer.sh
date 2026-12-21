#!/usr/bin/env bash

stage_consumer() {
    local root=$1 fixture=$2 scratch=$3 packed digest
    packed=$(
        cd -- "$root" || exit 1
        local work
        work=$(mktemp -d ./.hirsel-pack-XXXXXXXX) || exit 1
        trap 'rm -rf -- "$work"' EXIT
        hirsel pack . --locked --output "$work/analytics.hpkg" || exit 1
        mv -- "$work/analytics.hpkg" "$scratch/"
    )
    read -r _ _ digest <<< "$packed"
    if [[ ! $digest =~ ^sha256:[0-9a-f]{64}$ ]]; then
        printf '%s\n' "$packed" >&2
        return 1
    fi
    sed "s/@ANALYTICS_ROOT@/$digest/" "$root/tools/$fixture/hirsel.hdata.in" > "$scratch/hirsel.hdata"
    cp "$root/tools/$fixture/main.hirsel" "$scratch/"
    (cd -- "$scratch" && hirsel lock .)
}
