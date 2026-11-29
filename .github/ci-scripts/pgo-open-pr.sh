#!/usr/bin/env bash
# Commit a new default.pgo on the PGO_BRANCH branch and open, or update, the pull request (docs/pgo.md).
#   pgo-open-pr.sh PROFILE BODY_FILE
# Environment: GH_TOKEN (the workflow token), REPO (owner/name), BASE_SHA (the commit of the default branch that the
# profile was produced on), PGO_BRANCH (the fixed branch name: a rerun updates the same pull request).
#
# The commit is made with the GraphQL createCommitOnBranch mutation, so GitHub creates and signs it: there is no git
# push and no signing key in the workflow.
set -euo pipefail

profile=${1:?profile}
body=${2:?body file}
: "${GH_TOKEN:?}" "${REPO:?}" "${BASE_SHA:?}" "${PGO_BRANCH:?}"

path=cmd/relayproxy/default.pgo
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if head=$(gh api "repos/$REPO/git/ref/heads/$PGO_BRANCH" --jq .object.sha 2> /dev/null); then
	echo "the branch exists at $head: the commit goes on top of it"
else
	gh api "repos/$REPO/git/refs" -f "ref=refs/heads/$PGO_BRANCH" -f "sha=$BASE_SHA" > /dev/null
	head=$BASE_SHA
fi

jq -n --arg repo "$REPO" --arg branch "$PGO_BRANCH" --arg head "$head" --arg path "$path" --rawfile body "$body" \
	--arg contents "$(base64 -w0 "$profile")" '
	{ query: "mutation($input: CreateCommitOnBranchInput!) { createCommitOnBranch(input: $input) { commit { oid } } }",
	  variables: { input: {
	    branch: { repositoryNameWithOwner: $repo, branchName: $branch },
	    expectedHeadOid: $head,
	    message: { headline: "perf: refresh the PGO profile of the relay proxy",
	               body: "Produced by the PGO workflow from the fleet workload (docs/pgo.md)." },
	    fileChanges: { additions: [ { path: $path, contents: $contents } ] } } } }' > "$work/request.json"
gh api graphql --input "$work/request.json" --jq .data.createCommitOnBranch.commit.oid

title="perf: refresh the PGO profile of the relay proxy"
number=$(gh pr list --repo "$REPO" --head "$PGO_BRANCH" --state open --json number --jq '.[0].number // empty')
if [[ -n "$number" ]]; then
	gh pr edit "$number" --repo "$REPO" --title "$title" --body-file "$body"
	echo "updated pull request #$number"
else
	gh pr create --repo "$REPO" --base main --head "$PGO_BRANCH" --title "$title" --body-file "$body"
fi
