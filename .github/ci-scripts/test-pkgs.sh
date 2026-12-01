#!/usr/bin/env bash
# Print the import paths of the root-module packages that belong to a test group.
# CI and `make test-*` both use it, so a package can never fall between jobs.
#
#   unit-cmd        cmd/...
#   unit-plugins    exporter/... retriever/... notifier/...
#   unit-rest       every other package
#   unit-all        every package (the three groups above together)
#   integration     packages with a docker-tagged test file that are not e2e packages, and the e2e packages
#                   that have a docker-only test without E2E in its name; `task test-integration` runs them
#                   with -skip E2E
#   e2e             packages with a docker-tagged test function whose name contains E2E;
#                   `task test-e2e` runs those with -run E2E. The selection is by test
#                   function, not by file name, so a test cannot fall between the jobs
#   check           fail unless the unit-* shards are disjoint and cover `go list ./...`,
#                   and unless every docker-only test sits in a package of the job that runs it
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

# The docker-only tests of a package: the Test functions of the test files that Go compiles only with the docker tag
# (no build of the tests; `go list` evaluates the constraints). $1 is the import path; the other arguments are the
# arguments of grep that select among the names ("E2E", or "-v E2E").
docker_only_tests() {
	local pkg=$1 dir file
	shift
	dir=$(go list -f '{{.Dir}}' "$pkg")
	for file in $(grep -vxFf <(go_test_files "" "$pkg") <(go_test_files docker "$pkg")); do
		grep -ohE '^func Test[A-Za-z0-9_]*' "$dir/$file" | sed 's/^func //' | grep -vx TestMain
	done | grep "$@" || true
}

# The names of the test files of a package that Go compiles with the tags $1 (empty: none).
go_test_files() {
	go list -tags="$1" -f '{{join .TestGoFiles "\n"}}{{"\n"}}{{join .XTestGoFiles "\n"}}' "$2" 2>/dev/null | grep . || true
}

# integration: every package with a docker-tagged file that is not an e2e package, and the e2e packages that have a
# docker-only test without E2E in its name (it would run nowhere else). The other tests of an e2e package run in the
# unit shards, so the integration job does not repeat them.
integration_pkgs() {
	local e2e pkg
	e2e=$(docker_pkgs e2e)
	for pkg in $(docker_pkgs all); do
		if ! grep -qx "$pkg" <<<"$e2e" || [[ -n $(docker_only_tests "$pkg" -v E2E) ]]; then
			echo "$pkg"
		fi
	done
}

# Fail when a test that exists only under the docker tag would run in no job: one with E2E in its name in a package the
# e2e group lacks (`-skip E2E` drops it), or one without E2E in a package the integration group lacks.
check_docker_tests_selected() {
	local e2e integration pkg bad=0 only
	e2e=$(docker_pkgs e2e)
	integration=$(integration_pkgs)
	for pkg in $(docker_pkgs all); do
		only=$(docker_only_tests "$pkg" E2E)
		if [[ -n $only ]] && ! grep -qx "$pkg" <<<"$e2e"; then
			echo "::error::$pkg has docker E2E tests no job runs: $(echo $only)" >&2
			bad=1
		fi

		only=$(docker_only_tests "$pkg" -v E2E)
		if [[ -n $only ]] && ! grep -qx "$pkg" <<<"$integration"; then
			echo "::error::$pkg has docker tests no job runs: $(echo $only)" >&2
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
integration) integration_pkgs ;;
e2e) docker_pkgs e2e ;;
check)
	expected=$(all_pkgs | sort)
	actual=$( { unit_cmd; unit_plugins; unit_rest; } | sort)
	if ! diff <(echo "$expected") <(echo "$actual") > /dev/null; then
		echo "::error::unit shards do not partition 'go list ./...'" >&2
		diff <(echo "$expected") <(echo "$actual") >&2 || true
		exit 1
	fi
	check_docker_tests_selected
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
