#!/usr/bin/env bash
# Print the body of the profile refresh pull request from the files of the pgo workflow (docs/dev/pgo.md).
#   pgo-pr-body.sh DIR     DIR holds top.txt (the top functions of the new profile) and overlap.txt (information only)
# Environment: PGO_COMMIT (the commit that was profiled), PGO_DATE (default: today, UTC).
set -euo pipefail

dir=${1:?directory of the profile files}
commit=${PGO_COMMIT:?commit that was profiled}
date=${PGO_DATE:-$(date -u +%F)}

cat <<BODY
Weekly refresh of \`cmd/relayproxy/default.pgo\` (the PGO workflow, docs/dev/pgo.md).

- Date: ${date}
- Commit profiled: ${commit}
- Workload: the fleet workload, full size, fixed number of requests, steady state only, samples of the relay's HTTP server only.

The refresh is not gated by a benchmark: the profile is always updated. The \`fleet-full\` test still takes about 50 minutes
and runs beside the profile job, not before it. To measure the profile by hand: \`task pgo-bench PGO_NEW=<the profile of this branch>\`.

## Merging

This pull request was opened by the workflow with its \`GITHUB_TOKEN\`. The workflow never merges, approves or enables
auto-merge: a maintainer reviews and merges it by hand. A pull request opened with \`GITHUB_TOKEN\` does not start CI: close
and reopen it to start the required \`ci-ok\` check.

## Top functions of the new profile

\`\`\`
$(cat "$dir/top.txt")
\`\`\`

## Overlap with the committed profile (information only)

\`\`\`
$(cat "$dir/overlap.txt")
\`\`\`

Part of #84
BODY
