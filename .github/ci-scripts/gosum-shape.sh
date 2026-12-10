#!/usr/bin/env bash
# Every line of every go.sum in the tree must have the go.sum shape `<module> <version>[/go.mod] h1:<hash>`.
#
# Why: gitleaks skips go.mod and go.sum by path for every rule (its built-in allowlist, inherited through
# `useDefault = true` in .gitleaks.toml; it cannot be narrowed from the config). Without this check a secret written on a
# go.sum line would never be scanned.
#
# Usage: gosum-shape.sh [directory]   (defaults to the current directory)
set -euo pipefail

root=${1:-.}
fail=0
while IFS= read -r -d '' file; do
	if bad=$(grep -nvE '^[^[:space:]]+ v[^[:space:]]+ h1:[A-Za-z0-9+/=]+$' "$file"); then
		echo "FAIL $file: lines that are not of the go.sum shape (gitleaks does not scan go.sum):" >&2
		printf '%s\n' "$bad" | sed -E 's/^([0-9]+):.*/  line \1/' >&2
		fail=1
	fi
done < <(find "$root" -name go.sum -not -path '*/node_modules/*' -print0)

exit "$fail"
