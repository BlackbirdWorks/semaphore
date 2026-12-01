#!/usr/bin/env bash
# Print the import paths of the root-module packages that belong to a test group.
# CI and `make test-*` both use it, so a package can never fall between jobs.
#
#   unit-cmd        cmd/...
#   unit-plugins    exporter/... retriever/... notifier/...
#   unit-rest       every other package
#   unit-all        every package (the three groups above together)
#   integration     every package with a docker-tagged test file; `task test-integration`
#                   runs it with -skip E2E, so it runs the tests whose name has no E2E
#   e2e             packages with a docker-tagged test function whose name contains E2E;
#                   `task test-e2e` runs those with -run E2E. The selection is by test
#                   function, not by file name, so a test cannot fall between the jobs
#   check           fail unless the unit-* shards are disjoint and cover `go list ./...`,
#                   and unless every docker-only E2E test sits in an e2e package
#
# Run from anywhere; the script works on the root module.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

# Module path of the package in the root directory. `go list -m` would print every
# workspace module when a go.work file is active, which breaks the shard filters.
mod=$(go list -f '{{.Module.Path}}' .)
all_pkgs() { go list ./...; }

unit_cmd()     { all_pkgs | grep -E "^${mod}/cmd(/|$)" || true; }
unit_plugins() { all_pkgs | grep -E "^${mod}/(exporter|retriever|notifier)(/|$)" || true; }
unit_rest()    { all_pkgs | grep -vE "^${mod}/(cmd|exporter|retriever|notifier)(/|$)" || true; }

# Packages (import paths) having a docker-tagged _test.go file. $1 selects "all"
# (any docker-tagged test file) or "e2e" (one that declares a test function whose
# name contains E2E: the functions `go test -run E2E` selects).
docker_pkgs() {
	local kind=$1 dirs files
	files=$(grep -rlE --include='*_test.go' '^//go:build .*\bdocker\b' . \
		--exclude-dir=vendor --exclude-dir=.git --exclude-dir=node_modules 2>/dev/null || true)
	if [[ $kind == e2e && -n $files ]]; then
		# shellcheck disable=SC2086
		files=$(grep -lE '^func Test[A-Za-z0-9_]*E2E' $files || true)
	fi
	dirs=$(for f in $files; do dirname "$f"; done | sort -u)
	# Keep only directories that are packages of the root module.
	for d in $dirs; do
		go list -tags=docker "$d" 2>/dev/null || true
	done | sort -u
}

# Fail when a test that exists only under the docker tag has E2E in its name and its
# package is not an e2e package: `-skip E2E` would drop it and no job would run it.
check_e2e_selected() {
	local e2e pkg only bad=0
	e2e=$(docker_pkgs e2e)
	for pkg in $(docker_pkgs all); do
		only=$(grep -vxFf <(go test -list 'E2E' "$pkg" 2>/dev/null) \
			<(go test -tags=docker -list 'E2E' "$pkg" 2>/dev/null | grep '^Test') || true)
		if [[ -n $only ]] && ! grep -qx "$pkg" <<<"$e2e"; then
			echo "::error::$pkg has docker E2E tests no job runs: $(echo $only)" >&2
			bad=1
		fi
	done
	return $bad
}

case "${1:-}" in
unit-cmd) unit_cmd ;;
unit-plugins) unit_plugins ;;
unit-rest) unit_rest ;;
unit-all) all_pkgs ;;
integration) docker_pkgs all ;;
e2e) docker_pkgs e2e ;;
check)
	expected=$(all_pkgs | sort)
	actual=$( { unit_cmd; unit_plugins; unit_rest; } | sort)
	if ! diff <(echo "$expected") <(echo "$actual") > /dev/null; then
		echo "::error::unit shards do not partition 'go list ./...'" >&2
		diff <(echo "$expected") <(echo "$actual") >&2 || true
		exit 1
	fi
	check_e2e_selected
	for g in integration e2e; do
		[[ -n "$("$0" "$g")" ]] || { echo "::error::group $g selects no package" >&2; exit 1; }
	done
	echo "OK: $(echo "$expected" | wc -l) packages, shards partition them; integration=$("$0" integration | wc -l) e2e=$("$0" e2e | wc -l)"
	;;
*)
	echo "usage: $0 unit-cmd|unit-plugins|unit-rest|unit-all|integration|e2e|check" >&2
	exit 2
	;;
esac
