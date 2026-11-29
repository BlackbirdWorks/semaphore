#!/usr/bin/env bash
# Profile-guided optimisation helpers of the relay proxy (docs/pgo.md). Run from anywhere; works on the root module.
#
#   profile OUT              run the fleet workload and write the filtered CPU profile to OUT
#   check BINARY             fail unless BINARY was built with a PGO profile (go version -m shows -pgo=)
#   overlap OLD NEW [N]      print the share of the top N (default 30) functions by flat time of OLD that NEW also has
#   bench OUTDIR NAME=PROFILE...
#                            build the hot-path benchmark binaries once per variant (PROFILE is a file or "off") and run
#                            them interleaved; write OUTDIR/<variant>/<package>.txt, OUTDIR/tables.txt (every variant against
#                            the first) and, with three variants, OUTDIR/last-vs-previous.txt (the last against the second)
#   regressions FILE...      read benchstat tables; print the rows with a significant slowdown or more allocations of at
#                            least PGO_REGRESSION_PCT (default 3) percent, and fail if there is one
#
# Environment:
#   PGO_REQUESTS     profiled requests of the workload (default 2000000)
#   PGO_SIZE         fleet size, small or full (default full)
#   PGO_BENCH_COUNT  runs of every benchmark, interleaved per round (default 10)
#   PGO_BENCH_TIME   -test.benchtime of every run (default 100ms: the whole set takes long at the default 1s)
#   PGO_BENCH_CPUS   CPUs the benchmark binaries are pinned to with taskset (default 2,3); empty: not pinned
set -euo pipefail
export LC_ALL=C

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

# The hot path of AGENTS.md: the packages whose benchmarks must not regress, with the relay handlers.
bench_pkgs=(. ./rules/parser ./modules/core/flagdef ./internal/cache ./cmd/relayproxy/corehttp ./cmd/relayproxy/handler/ofrep)

profile() {
	local out=$1 tmp
	tmp=$(mktemp -d "${TMPDIR:-/tmp}/pgo-profile.XXXXXX")
	trap 'rm -rf "$tmp"' RETURN
	SEMAPHORE_FLEET_SIZE="${PGO_SIZE:-full}" SEMAPHORE_PGO_REQUESTS="${PGO_REQUESTS:-2000000}" \
		SEMAPHORE_PGO_PROFILE="$tmp/raw.pb.gz" \
		go test -tags=pgo -run '^TestFleet_Profile$' -count=1 -timeout 60m ./internal/fleet
	# The relay runs in the test process next to the client of the workload. Keep the samples whose stack goes through
	# the HTTP server of the relay: the client goroutines and the test code are dropped. PGO matches on function names,
	# so the profile of the in-process relay applies to the relay binary.
	# The frame of Evaluator.RawVariation is hidden (its callers and callees stay): with it, the compiler inlines it into
	# its caller and its 144-byte result then escapes, which adds one allocation (72 to 216 B/op, 2 to 3 allocs/op) to
	# the corehttp single evaluation benchmark. AGENTS.md forbids more allocations on the hot path. Remove the hide when
	# the result no longer escapes after inlining (flagruntime/evaluator.go).
	go tool pprof -proto -focus='net/http\.\(\*conn\)\.serve$' -hide='flagruntime\.\(\*Evaluator\)\.RawVariation$' \
		-output "$out" "$tmp/raw.pb.gz" > /dev/null
	ls -l "$out"
	go tool pprof -top -nodecount=15 "$out" 2> /dev/null | sed -n 4,22p
}

check() {
	local bin=$1 info
	info=$(go version -m "$bin")
	if ! grep -Eq '^[[:space:]]+build[[:space:]]+-pgo=[^[:space:]]*default\.pgo$' <<< "$info"; then
		echo "::error::$bin was not built with default.pgo (no -pgo= build setting)" >&2
		grep -E 'build[[:space:]]+-pgo' <<< "$info" >&2 || true
		exit 1
	fi
	grep -E 'build[[:space:]]+-pgo' <<< "$info"
}

# top N functions by flat time, one name per line
top_names() {
	go tool pprof -top -flat -nodecount="$2" "$1" 2> /dev/null | awk '/^ *flat +flat%/ {on=1; next} on && NF >= 6 {print $6}' | sort -u
}

overlap() {
	local n=${3:-30} old new common
	old=$(top_names "$1" "$n")
	new=$(top_names "$2" "$n")
	common=$(comm -12 <(echo "$old") <(echo "$new") | wc -l)
	local total
	total=$(echo "$old" | wc -l)
	echo "overlap $common/$total functions of the top $n"
	awk -v c="$common" -v t="$total" 'BEGIN { printf "share %.2f\n", c / t }'
}

bench() {
	local out=$1 count=${PGO_BENCH_COUNT:-10} btime=${PGO_BENCH_TIME:-100ms} cpus=${PGO_BENCH_CPUS-2,3}
	shift
	local pin=()
	[[ -n "$cpus" ]] && command -v taskset > /dev/null && pin=(taskset -c "$cpus")
	local variants=() profiles=() spec
	for spec in "$@"; do
		variants+=("${spec%%=*}")
		profiles+=("${spec#*=}")
	done
	echo "load average: $(cut -d' ' -f1-3 /proc/loadavg)"
	local v pkg bin name i
	for i in "${!variants[@]}"; do
		v=${variants[$i]}
		mkdir -p "$out/$v"
		for pkg in "${bench_pkgs[@]}"; do
			name=$(echo "${pkg#./}" | tr '/.' '__')
			[[ "$pkg" == . ]] && name=root
			go test -c -tags=bench -pgo="${profiles[$i]}" -o "$out/$v/$name.test" "$pkg"
			: > "$out/$v/$name.txt"
		done
	done
	local round
	for ((round = 1; round <= count; round++)); do
		for i in "${!variants[@]}"; do
			v=${variants[$i]}
			for pkg in "${bench_pkgs[@]}"; do
				name=$(echo "${pkg#./}" | tr '/.' '__')
				[[ "$pkg" == . ]] && name=root
				bin="$out/$v/$name.test"
				(cd "$root/${pkg#./}" && "${pin[@]}" "$bin" -test.run '^$' -test.bench . -test.benchmem -test.count 1 -test.cpu 1 -test.benchtime "$btime") \
					>> "$out/$v/$name.txt" || { echo "::error::$v $name benchmark failed" >&2; exit 1; }
			done
		done
	done
	: > "$out/tables.txt"
	: > "$out/last-vs-previous.txt"
	for pkg in "${bench_pkgs[@]}"; do
		name=$(echo "${pkg#./}" | tr '/.' '__')
		[[ "$pkg" == . ]] && name=root
		local args=()
		for v in "${variants[@]}"; do args+=("$v=$out/$v/$name.txt"); done
		{ echo "### $pkg"; benchstat "${args[@]}"; } >> "$out/tables.txt"
		if ((${#variants[@]} >= 3)); then
			local n=${#variants[@]}
			{
				echo "### $pkg"
				benchstat "${variants[n - 2]}=$out/${variants[n - 2]}/$name.txt" "${variants[n - 1]}=$out/${variants[n - 1]}/$name.txt"
			} >> "$out/last-vs-previous.txt"
		fi
	done
	cat "$out/tables.txt"
}

# A row is a regression when its delta column is a significant positive change (benchstat prints ~ when the change is not
# significant) of at least the threshold. Every metric of the table counts: time, bytes and allocations per operation.
regressions() {
	local pct=${PGO_REGRESSION_PCT:-3}
	local found
	found=$(awk -v pct="$pct" '
		/^### / { pkg = $2 }
		$1 ~ /^geomean$/ { next }
		{
			for (i = 2; i <= NF; i++) {
				if ($i ~ /^\+[0-9.]+%$/ && $(i + 1) ~ /^\(p=/) {
					v = substr($i, 2, length($i) - 2) + 0
					if (v >= pct) { print pkg ": " $0 }
				}
			}
		}' "$@")
	if [[ -n "$found" ]]; then
		echo "$found"
		return 1
	fi
	echo "no regression of $pct% or more"
}

case "${1:-}" in
profile) profile "${2:?profile OUT}" ;;
check) check "${2:?check BINARY}" ;;
overlap) overlap "${2:?old}" "${3:?new}" "${4:-30}" ;;
bench) shift && bench "$@" ;;
regressions) shift && regressions "$@" ;;
*) echo "usage: $0 profile|check|overlap|bench ..." >&2; exit 2 ;;
esac
