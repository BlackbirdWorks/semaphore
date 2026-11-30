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

The refresh is not gated by a benchmark: the profile is always updated, after the full-size fleet test (\`fleet-full\`, about
50 minutes) passed. To measure the profile by hand: \`task pgo-bench PGO_NEW=<the profile of this branch>\`.

## Merging

This pull request was opened by the workflow. It starts CI by dispatching \`ci.yml\` on its branch (a pull request opened with
\`GITHUB_TOKEN\` starts no workflow by itself) and enables auto-merge (squash): it merges when \`ci-ok\` and the other required
checks pass. The workflow never approves it. If \`main\` moves first, auto-merge waits; close the pull request and the next run recreates the branch.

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
