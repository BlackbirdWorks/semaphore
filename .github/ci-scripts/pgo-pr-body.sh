#!/usr/bin/env bash
# Print the body of the profile refresh pull request from the files of the pgo workflow (docs/dev/pgo.md).
#   pgo-pr-body.sh DIR     DIR holds overlap.txt, decision.txt, regress-*.txt and the benchmark tables (../pgo-bench)
set -euo pipefail

dir=${1:?directory of the comparison files}
bench="$dir/../pgo-bench"
# A pull request body is at most 65536 characters: each benchstat table is cut well below that.
limit=${PGO_BODY_TABLE_BYTES:-20000}
table() {
	if (($(wc -c < "$1") > limit)); then
		head -c "$limit" "$1"
		printf '\n... cut at %s bytes; the whole table is in the artifact "pgo" of the run.\n' "$limit"
	else
		cat "$1"
	fi
}

cat <<BODY
Weekly refresh of \`cmd/relayproxy/default.pgo\` (the PGO workflow, docs/dev/pgo.md).

The profile comes from the fleet workload (full size, fixed number of requests, steady state only, samples of the relay's HTTP
server only). It is opened because its hot functions differ from the committed profile and no hot-path benchmark regressed.

## Merging

This pull request was opened by the workflow with its \`GITHUB_TOKEN\`. The workflow never merges, approves or enables
auto-merge: a maintainer reviews and merges it by hand. A pull request opened with \`GITHUB_TOKEN\` does not start CI: close
and reopen it to start the required \`ci-ok\` check.

## Decision

\`\`\`
$(cat "$dir/decision.txt")
$(cat "$dir/overlap.txt")
\`\`\`

- Differs: less than the minimum share of the top 30 functions by flat time (the committed profile's) is in the new profile.
- Regression: a significant slowdown or more allocations of ${PGO_REGRESSION_PCT:-3}% or more on a hot-path benchmark,
  new profile against the committed one, and against no profile.

## Benchmarks: no profile (off), committed profile, new profile

These numbers come from a shared CI runner, without pinned CPUs: they are indicative. The decision to merge uses the local
protocol of AGENTS.md (pinned CPUs, load under 3, interleaved binaries, \`benchstat\`); run it before merging:

\`\`\`shell
task pgo-bench PGO_NEW=<the profile of this branch>
\`\`\`

<details><summary>benchstat, every variant against no profile</summary>

\`\`\`
$(table "$bench/tables.txt")
\`\`\`

</details>

<details><summary>benchstat, new profile against the committed profile</summary>

\`\`\`
$(table "$bench/last-vs-previous.txt")
\`\`\`

</details>

Part of #84
BODY
