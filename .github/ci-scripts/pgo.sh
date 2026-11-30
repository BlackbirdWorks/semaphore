#!/usr/bin/env bash
# Profile-guided optimisation helpers of the relay proxy (docs/dev/pgo.md). Run from anywhere; works on the root module.
#
#   profile OUT              run the fleet workload and write the filtered CPU profile to OUT
#   check BINARY             fail unless BINARY was built with a PGO profile (go version -m shows -pgo=)
#   overlap OLD NEW [N]      print the share of the top N (default 30) functions by flat time of OLD that NEW also has
#   bench OUTDIR NAME=PROFILE...
#                            build the hot-path benchmark binaries once per variant (PROFILE is a file or "off") and run
#                            them interleaved; write OUTDIR/<variant>/<package>.txt, OUTDIR/tables.txt (every variant against
#                            the first) and, with three variants, OUTDIR/last-vs-previous.txt (the last against the second) and
#                            OUTDIR/last-vs-first.txt (the last against the first)
#   validate FILE            fail unless FILE is a plausible pprof profile (size bounds, parses, has samples): the check of the
#                            job that commits it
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
	if ! grep -Eq '^[[:space:]]+build[[:space:]]+-pgo=[^[:space:]]*/cmd/relayproxy/default\.pgo$' <<< "$info"; then
		echo "::error::$bin was not built with cmd/relayproxy/default.pgo (no -pgo= build setting)" >&2
		grep -E 'build[[:space:]]+-pgo' <<< "$info" >&2 || true
		exit 1
	fi
	grep -E 'build[[:space:]]+-pgo' <<< "$info"
}

# A profile that the write job may commit: bounded size, a gzip pprof protobuf that go tool pprof parses, with samples.
# The file is data from an earlier job: it is parsed, never executed.
validate() {
	local f=$1 min=${PGO_PROFILE_MIN_BYTES:-4096} max=${PGO_PROFILE_MAX_BYTES:-2097152} size top
	[[ -f "$f" && ! -L "$f" ]] || { echo "::error::$f is not a regular file" >&2; return 1; }
	size=$(stat -c %s "$f")
	if ((size < min || size > max)); then
		echo "::error::$f is $size bytes, outside $min..$max" >&2
		return 1
	fi
	top=$(go tool pprof -top -nodecount=5 "$f" 2> /dev/null) || { echo "::error::$f is not a pprof profile" >&2; return 1; }
	grep -Eq '^Showing nodes accounting for [0-9.]+[a-z]*, ' <<< "$top" || { echo "::error::$f has no samples" >&2; return 1; }
	echo "valid profile: $size bytes"
}

# top N functions by flat time, one name per line
top_names() {
	go tool pprof -top -flat -nodecount="$2" "$1" 2> /dev/null | awk '/^ *flat +flat%/ {on=1; next} on && NF >= 6 {print $6}' | sort -u
}

overlap() {
	local n=${3:-30} old new common
	old=$(top_names "$1" "$n")
	new=$(top_names "$2" "$n")
	local total
	total=$(grep -c . <<< "$old" || true)
	# fail safe: a profile that does not parse gives no names, and no names must not read as "differs"
	if ((total < n)) || (($(grep -c . <<< "$new" || true) < n)); then
		echo "::error::fewer than $n functions in a profile: not comparable" >&2
		return 1
	fi
	common=$(comm -12 <(echo "$old") <(echo "$new") | wc -l)
	echo "overlap $common/$total functions of the top $n"
	awk -v c="$common" -v t="$total" 'BEGIN { printf "share %.2f\n", c / t }'
}

bench() {
	local out count=${PGO_BENCH_COUNT:-10} btime=${PGO_BENCH_TIME:-100ms} cpus=${PGO_BENCH_CPUS-2,3}
	mkdir -p "$1"
	out=$(cd "$1" && pwd) # absolute: the binaries are run from the package directories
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
	: > "$out/last-vs-first.txt"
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
			{
				echo "### $pkg"
				benchstat "${variants[0]}=$out/${variants[0]}/$name.txt" "${variants[n - 1]}=$out/${variants[n - 1]}/$name.txt"
			} >> "$out/last-vs-first.txt"
		fi
	done
	cat "$out/tables.txt"
}

# A row is a regression when its delta column is a significant positive change (benchstat prints ~ when the change is not
# significant) of at least the threshold. Every metric of the table counts: time, bytes and allocations per operation.
regressions() {
	local pct=${PGO_REGRESSION_PCT:-3}
	local found f
	# fail safe: a table that is missing, empty or has no comparison row (benchstat failed, or its output changed) is
	# "unknown", and unknown must not read as "no regression"
	for f in "$@"; do
		if [[ ! -s "$f" ]] || ! grep -Eq '^### ' "$f" || ! grep -Eq '(~|[-+][0-9.]+%) +\(p=' "$f"; then
			echo "::error::$f has no benchstat comparison row: cannot tell whether there is a regression" >&2
			return 2
		fi
	done
	found=$(awk -v pct="$pct" '
		/^### / { pkg = $2 }
		$1 ~ /^geomean$/ { next }
		{
			for (i = 2; i <= NF; i++) {
				# a significant change from a zero baseline has no percentage: benchstat prints ?
				if ($i == "?" && $(i + 1) ~ /^\(p=/) { print pkg ": " $0 }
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
validate) validate "${2:?validate FILE}" ;;
overlap) overlap "${2:?old}" "${3:?new}" "${4:-30}" ;;
bench) shift && bench "$@" ;;
regressions) shift && regressions "$@" ;;
*) echo "usage: $0 profile|check|validate|overlap|bench|regressions ..." >&2; exit 2 ;;
esac
