#!/usr/bin/env bash
# Emit only the notices for dependencies linked into this build.
set -euo pipefail
export LC_ALL=C
go list -deps -mod=readonly -f '{{if and .Module .Module.Version (not .Module.Replace)}}{{.Module.Path}} {{.Module.Version}} {{.Module.Dir}}{{end}}' . |
    sort -u |
    while read -r name version dir; do
        [[ -n $name ]] || continue
        printf '\n%s %s\n\n' "$name" "$version"
        cat "$dir/LICENSE"
        for file in NOTICE NOTICE.txt PATENTS; do
            if [[ -f "$dir/$file" ]]; then
                printf '\n'
                cat "$dir/$file"
            fi
        done
    done
