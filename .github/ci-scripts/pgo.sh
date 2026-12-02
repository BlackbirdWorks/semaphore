#!/usr/bin/env bash
# Profile-guided optimisation helpers of the relay proxy (docs/dev/pgo.md). Run from anywhere; works on the root module.
#
#   profile OUT              run every fleet test group (no -race), keep the relay's samples of each, merge them into OUT
#   check BINARY             fail unless BINARY was built with a PGO profile (go version -m shows -pgo=)
#   overlap OLD NEW [N]      print the share of the top N (default 30) functions by flat time of OLD that NEW also has
#   bench OUTDIR NAME=PROFILE...
#                            build the hot-path benchmark binaries once per variant (PROFILE is a file or "off") and run
#                            them interleaved; write OUTDIR/<variant>/<package>.txt and
#                            OUTDIR/tables.txt (every variant against the first). A manual tool, not a gate of the weekly run
#   validate FILE            fail unless FILE is a plausible pprof profile (size bounds, parses, has samples): the check of the
#                            profile job and of the job that commits it
#   changed OLD NEW          print changed=false when NEW is byte-identical to OLD (nothing to commit), changed=true otherwise
#
# Environment:
#   PGO_REQUESTS     profiled requests of TestFleet_Profile (default 2000000)
#   PGO_SIZE         fleet size, small or full (default full)
#   PGO_PROFILE_DIR  keep the profile of every group of `profile` here (default: a temporary directory, removed)
#   PGO_BENCH_COUNT  runs of every benchmark, interleaved per round (default 10)
#   PGO_BENCH_TIME   -test.benchtime of every run (default 100ms: the whole set takes long at the default 1s)
#   PGO_BENCH_CPUS   CPUs the benchmark binaries are pinned to with taskset (default 2,3); empty: not pinned
set -euo pipefail
export LC_ALL=C

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

# The hot path of AGENTS.md: the packages whose benchmarks must not regress, with the relay handlers.
bench_pkgs=(. ./rules/parser ./modules/core/flagdef ./internal/cache ./cmd/relayproxy/corehttp ./cmd/relayproxy/handler/ofrep)

# The groups of the profile: NAME|TAGS|TEST PATTERN. One go test per group, so each writes its own CPU profile. TAGS is a
# go build tag list, empty for none. The groups with the docker tag need the emulator image (pulled by the test helpers).
profile_groups=(
	'steady|pgo|^TestFleet_Profile$'
	'stores||^TestFleet_FileStore$'
	'exporters||^TestE2E_FleetEvents_(File|Webhook|Log|Kafka|PubSub)Exporter$'
	'failing||^TestE2E_FleetEvents_FailingExporter$'
	'docker|docker|^TestE2E_Fleet(S3Store|Events_(S3|SQS|Kinesis)Exporter)$'
)

# The relay runs in the test process, next to the generator, the checks, the fake servers and the emulator clients. The
# samples that count are the relay's. A sample is the relay's when its stack has a frame of the module outside the test
# code (internal/fleet, testhelpers). The steady group is filtered the stricter way it always was: the stack goes through
# the HTTP server of the relay (its client goroutines have no such frame, its fake servers do not exist).
relay_focus='github\.com/blackbirdworks/semaphore/'
test_ignore='semaphore/(internal/fleet|testhelpers)'
serve_focus='net/http\.\(\*conn\)\.serve$'
# The frame of Evaluator.RawVariation is hidden (its callers and callees stay): with it, the compiler inlines it into
# its caller and its 144-byte result then escapes, which adds one allocation (72 to 216 B/op, 2 to 3 allocs/op) to
# the corehttp single evaluation benchmark. AGENTS.md forbids more allocations on the hot path. Remove the hide when
# the result no longer escapes after inlining (flagruntime/evaluator.go).
hide_frame='flagruntime\.\(\*Evaluator\)\.RawVariation$'

# profile OUT: run every group one after the other (a group that fails fails the command), keep the relay's samples of
# each, merge them into OUT. $PGO_PROFILE_DIR (default: a temporary directory that is removed) receives, per group,
# <name>.pprof (the whole process) and <name>.relay.pb.gz (the relay's samples): the files that make OUT.
profile() {
	local out=$1 dir=${PGO_PROFILE_DIR:-} spec name tags pattern cpu files=() tmp
	tmp=$(mktemp -d "${TMPDIR:-/tmp}/pgo-profile.XXXXXX")
	trap 'rm -rf "$tmp"' RETURN
	[[ -n "$dir" ]] || dir=$tmp
	mkdir -p "$dir"
	# absolute: a test binary runs in its package directory (internal/fleet), so a relative SEMAPHORE_PGO_PROFILE would
	# name a directory that does not exist there (the failure of PGO_PROFILE_DIR=out/pgo/groups in the weekly run)
	dir=$(cd "$dir" && pwd)
	for spec in "${profile_groups[@]}"; do
		IFS='|' read -r name tags pattern <<< "$spec"
		# the steady test starts its own CPU profile (after its warm-up): go test cannot profile it as well
		cpu=1
		[[ "$name" != steady ]] || cpu=
		echo "== profile group $name: $pattern"
		# -pgo=off: a profile must not be shaped by the previous one. No -race: its instrumentation would skew the weights.
		SEMAPHORE_FLEET_SIZE="${PGO_SIZE:-full}" SEMAPHORE_PGO_REQUESTS="${PGO_REQUESTS:-2000000}" \
			SEMAPHORE_PGO_PROFILE="$dir/$name.pb.gz" \
			go test ${tags:+-tags="$tags"} -pgo=off -run "$pattern" -count=1 -timeout 60m \
			${cpu:+-cpuprofile "$dir/$name.pprof"} -o "$dir/$name.test" ./internal/fleet
		# the steady test writes to SEMAPHORE_PGO_PROFILE; the others to -cpuprofile
		[[ -n "$cpu" ]] || { [[ ! -s "$dir/$name.pb.gz" ]] || mv "$dir/$name.pb.gz" "$dir/$name.pprof"; }
		[[ -s "$dir/$name.pprof" ]] || { echo "::error::group $name wrote no CPU profile" >&2; return 1; }
		if [[ -n "$cpu" ]]; then
			go tool pprof -proto -focus="$relay_focus" -ignore="$test_ignore" -hide="$hide_frame" \
				-output "$dir/$name.relay.pb.gz" "$dir/$name.pprof" > /dev/null
		else
			go tool pprof -proto -focus="$serve_focus" -hide="$hide_frame" \
				-output "$dir/$name.relay.pb.gz" "$dir/$name.pprof" > /dev/null
		fi
		echo "group $name: $(profile_total "$dir/$name.pprof") in the process, $(profile_total "$dir/$name.relay.pb.gz") the relay's"
		files+=("$dir/$name.relay.pb.gz")
	done
	go tool pprof -proto -output "$out" "${files[@]}" > /dev/null
	ls -l "$out"
	go tool pprof -top -nodecount=15 "$out" 2> /dev/null | sed -n 4,22p
}

# total samples of a profile, as pprof prints it (for example 5.16s)
profile_total() {
	go tool pprof -top -nodecount=1 "$1" 2> /dev/null | sed -n 's/^Duration:.*Total samples = \([^ ]*\) .*/\1/p'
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
	for pkg in "${bench_pkgs[@]}"; do
		name=$(echo "${pkg#./}" | tr '/.' '__')
		[[ "$pkg" == . ]] && name=root
		local args=()
		for v in "${variants[@]}"; do args+=("$v=$out/$v/$name.txt"); done
		{ echo "### $pkg"; benchstat "${args[@]}"; } >> "$out/tables.txt"
	done
	cat "$out/tables.txt"
}

changed() {
	if cmp -s "$1" "$2"; then
		echo "changed=false"
	else
		echo "changed=true"
	fi
}

case "${1:-}" in
profile) profile "${2:?profile OUT}" ;;
check) check "${2:?check BINARY}" ;;
validate) validate "${2:?validate FILE}" ;;
overlap) overlap "${2:?old}" "${3:?new}" "${4:-30}" ;;
bench) shift && bench "$@" ;;
changed) changed "${2:?old}" "${3:?new}" ;;
*) echo "usage: $0 profile|check|validate|overlap|changed|bench ..." >&2; exit 2 ;;
esac
