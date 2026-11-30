#!/usr/bin/env bash
# Commit a new default.pgo on the PGO_BRANCH branch and open, or update, the pull request (docs/dev/pgo.md).
#   pgo-open-pr.sh PROFILE BODY_FILE
# Environment: GH_TOKEN (the workflow token), REPO (owner/name), BASE_SHA (the commit of the default branch that the
# profile was produced on), PGO_BRANCH (the fixed branch name: a rerun updates the same pull request),
# PGO_TOKEN_KIND (github: GITHUB_TOKEN, whose pull request starts no workflow; custom: PGO_PR_TOKEN, whose does; default github).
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

# The profile and the body come from an earlier job: they are data. The profile is checked, never run.
[[ "$BASE_SHA" =~ ^[0-9a-f]{40}$ ]] || { echo "::error::BASE_SHA is not a commit id" >&2; exit 1; }
"$(dirname "$0")/pgo.sh" validate "$profile"

title="perf: refresh the PGO profile of the relay proxy"
number=$(gh pr list --repo "$REPO" --head "$PGO_BRANCH" --state open --json number --jq '.[0].number // empty')

if head=$(gh api "repos/$REPO/git/ref/heads/$PGO_BRANCH" --jq .object.sha 2> /dev/null); then
	if [[ -n "$number" ]]; then
		# an open pull request: add the commit on top, so edits of a maintainer on the branch stay
		echo "the branch exists at $head with the open pull request #$number: the commit goes on top of it"
	else
		# no open pull request: the branch is a leftover of a merged or closed one and is behind main (a commit on top
		# of it would conflict with the squash merge of the earlier profile). It belongs to the workflow: start again.
		echo "the branch exists at $head without an open pull request: recreated from $BASE_SHA"
		gh api -X DELETE "repos/$REPO/git/refs/heads/$PGO_BRANCH"
		gh api "repos/$REPO/git/refs" -f "ref=refs/heads/$PGO_BRANCH" -f "sha=$BASE_SHA" > /dev/null
		head=$BASE_SHA
	fi
else
	gh api "repos/$REPO/git/refs" -f "ref=refs/heads/$PGO_BRANCH" -f "sha=$BASE_SHA" > /dev/null
	head=$BASE_SHA
fi

# The content goes through files: 344 KB of base64 is over the 128 KB limit of one command line argument.
base64 -w0 "$profile" > "$work/contents.b64"
jq -n --arg repo "$REPO" --arg branch "$PGO_BRANCH" --arg head "$head" --arg path "$path" --arg headline "$title" \
	--rawfile contents "$work/contents.b64" '
	{ query: "mutation($input: CreateCommitOnBranchInput!) { createCommitOnBranch(input: $input) { commit { oid } } }",
	  variables: { input: {
	    branch: { repositoryNameWithOwner: $repo, branchName: $branch },
	    expectedHeadOid: $head,
	    message: { headline: $headline,
	               body: "Produced by the PGO workflow from the fleet workload (docs/dev/pgo.md)." },
	    fileChanges: { additions: [ { path: $path, contents: $contents } ] } } } }' > "$work/request.json"
oid=$(gh api graphql --input "$work/request.json" --jq '.data.createCommitOnBranch.commit.oid // empty')
[[ -n "$oid" ]] || { echo "::error::createCommitOnBranch returned no commit" >&2; exit 1; }
echo "commit $oid on $PGO_BRANCH"

if [[ -n "$number" ]]; then
	gh pr edit "$number" --repo "$REPO" --title "$title" --body-file "$body"
	echo "updated pull request #$number"
else
	gh pr create --repo "$REPO" --base main --head "$PGO_BRANCH" --title "$title" --body-file "$body"
	number=$(gh pr list --repo "$REPO" --head "$PGO_BRANCH" --state open --json number --jq '.[0].number // empty')
	[[ -n "$number" ]] || { echo "::error::the pull request was not found after it was created" >&2; exit 1; }
fi

# A pull request opened with GITHUB_TOKEN starts no workflow, so the required ci-ok check would never appear: run ci.yml on
# the branch by hand (workflow_dispatch is one of the two events the token may start). A custom token starts CI by itself.
if [[ "${PGO_TOKEN_KIND:-github}" != custom ]]; then
	gh workflow run ci.yml --repo "$REPO" --ref "$PGO_BRANCH"
	echo "dispatched ci.yml on $PGO_BRANCH"
fi
# The merge happens by itself when the required checks pass; it waits if main moves first (the next run recreates the branch).
gh pr merge "$number" --repo "$REPO" --auto --squash
echo "auto-merge enabled on pull request #$number"
