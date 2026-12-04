#!/usr/bin/env bash
# Print the import paths of the root-module packages that belong to a test group.
# CI and `make test-*` both use it, so a package can never fall between jobs.
#
#   unit-cmd        cmd/... internal/relay/...
#   unit-plugins    exporter/... retriever/... notifier/...
#   unit-rest       every other package
#   unit-all        every package (the three groups above together)
#   integration     packages with a docker-only test (a test file that Go compiles only with -tags=docker, whatever
#                   its build line) whose name has no E2E; `task test-integration` runs them with -skip E2E
#   e2e             packages with a docker-only test whose name contains E2E; `task test-e2e` runs them with
#                   -run E2E. The selection is by test function, not by file name, so a test cannot fall
#                   between the jobs; a package with tests of both kinds is in both groups
#   check           fail unless the unit-* shards are disjoint and cover `go list ./...`,
#                   and unless every docker-only test sits in a package of the job that runs it, and every
#                   test with E2E in its name in an e2e package
#
# Run from anywhere; the script works on the root module.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

# Module path of the package in the root directory. `go list -m` would print every
# workspace module when a go.work file is active, which breaks the shard filters.
mod=$(go list -f '{{.Module.Path}}' .)
all_pkgs() { go list ./...; }

unit_cmd()     { all_pkgs | grep -E "^${mod}/(cmd|internal/relay)(/|$)" || true; }
unit_plugins() { all_pkgs | grep -E "^${mod}/(exporter|retriever|notifier)(/|$)" || true; }
unit_rest()    { all_pkgs | grep -vE "^${mod}/(cmd|internal/relay|exporter|retriever|notifier)(/|$)" || true; }

# One line per Test function of the root module, as "<import path> <only|any> <file> <E2E|PLAIN>":
#   only   the file is compiled with -tags=docker and not without it, whatever its build line looks like
#          (`//go:build docker`, a legacy `// +build docker`, `docker && linux`): Go itself says which files these are
#          (`go list` of the test files, with and without the tag), so no grep of build lines decides it
#   any    the file is compiled in both builds
#   E2E    the name contains E2E, so `go test -run E2E` selects it (and `-skip E2E` drops it); PLAIN: it does not
# TestMain is not a test. A package whose files all need the tag is listed with the tag only, and is not an error.
# The result is computed once per run of the script.
facts() {
	if [[ -z ${facts_cache+x} ]]; then
		local fmt='{{.ImportPath}}|{{.Dir}}|{{join .TestGoFiles ","}}{{","}}{{join .XTestGoFiles ","}}'
		local -A plain=()
		local pkg dir files file scope name kind
		while IFS='|' read -r pkg dir files; do
			plain[$pkg]=",$files,"
		done < <(go list -e -f "$fmt" ./...)
		facts_cache=$(
			while IFS='|' read -r pkg dir files; do
				for file in ${files//,/ }; do
					scope=only
					[[ ${plain[$pkg]:-} == *",$file,"* ]] && scope=any
					for name in $(grep -ohE '^func Test[A-Za-z0-9_]*' "$dir/$file" | sed 's/^func //' | grep -vx TestMain); do
						kind=PLAIN
						[[ $name == *E2E* ]] && kind=E2E
						echo "$pkg $scope $file $kind"
					done
				done
			done < <(go list -e -tags=docker -f "$fmt" ./...)
		)
	fi
	printf '%s\n' "$facts_cache"
}

# e2e: packages with a docker-only test whose name contains E2E; `task test-e2e` runs them with -run E2E.
e2e_pkgs() { facts | awk '$2 == "only" && $4 == "E2E" { print $1 }' | sort -u; }

# integration: packages with a docker-only test whose name does not contain E2E; `task test-integration` runs them with
# -skip E2E. A package with tests of both kinds is in both groups, and each test runs once.
integration_pkgs() { facts | awk '$2 == "only" && $4 == "PLAIN" { print $1 }' | sort -u; }

# Fail when a test would run in no job, judged from the facts and the groups as the jobs get them from this script:
#   a docker-only test is in a package of the group that runs it (E2E in the name: e2e; otherwise integration), and
#   a test with E2E in its name is in an e2e package even when its file also builds without the tag, so that the e2e job,
#   which has the emulator, runs it too.
check_docker_tests_selected() {
	local e2e integration bad=0 pkg scope file kind
	e2e=$("$0" e2e)
	integration=$("$0" integration)
	while read -r pkg scope file kind; do
		if [[ $kind == E2E ]] && ! grep -qx "$pkg" <<<"$e2e"; then
			echo "::error::$pkg: $file has a test with E2E in its name that the e2e job does not run" >&2
			bad=1
		fi

		if [[ $scope == only && $kind == PLAIN ]] && ! grep -qx "$pkg" <<<"$integration"; then
			echo "::error::$pkg: $file has a docker-only test that the integration job does not run" >&2
			bad=1
		fi
	done < <(facts | sort -u)
	return $bad
}

case "${1:-}" in
unit-cmd) unit_cmd ;;
unit-plugins) unit_plugins ;;
unit-rest) unit_rest ;;
unit-all) all_pkgs ;;
integration) integration_pkgs ;;
e2e) e2e_pkgs ;;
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
