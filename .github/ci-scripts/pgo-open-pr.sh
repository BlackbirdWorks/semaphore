#!/usr/bin/env bash
# Commit a new default.pgo on the PGO_BRANCH branch and open, or update, the pull request (docs/dev/pgo.md).
#   pgo-open-pr.sh PROFILE BODY_FILE
# Environment: GH_TOKEN (the workflow token), REPO (owner/name), BASE_SHA (the commit of the default branch that the
# profile was measured on: only named in the log, the branch starts at the head of main as it is NOW), PGO_BRANCH
# (the fixed branch name: a rerun updates the same pull request), PGO_TOKEN_KIND (github: GITHUB_TOKEN, whose pull
# request starts no workflow; custom: PGO_PR_TOKEN, whose does; default github).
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

# The branch starts at the head of main at this moment, not at BASE_SHA: the run takes an hour, and a branch whose workflow
# files differ from main is refused to a token that has no workflows permission (the GITHUB_TOKEN never has it).
create_branch() {
	local tip
	tip=$(gh api "repos/$REPO/git/ref/heads/main" --jq .object.sha) || {
		echo "::error::cannot read the head of main (step: read main)" >&2
		exit 1
	}
	[[ "$tip" =~ ^[0-9a-f]{40}$ ]] || { echo "::error::the head of main is not a commit id: $tip" >&2; exit 1; }
	echo "the profile was measured at $BASE_SHA; the branch starts at the head of main, $tip" >&2
	gh api "repos/$REPO/git/refs" -f "ref=refs/heads/$PGO_BRANCH" -f "sha=$tip" > /dev/null || {
		echo "::error::cannot create the branch $PGO_BRANCH at $tip (step: create the branch). If the message says the" \
			"resource is not accessible, a workflow file differs from the default branch and GITHUB_TOKEN may not" \
			"create such a ref: set the secret PGO_PR_TOKEN (PGO_TOKEN_KIND=custom), docs/dev/pgo.md" >&2
		exit 1
	}
	printf '%s' "$tip"
}

title="perf: refresh the PGO profile of the relay proxy"
number=$(gh pr list --repo "$REPO" --head "$PGO_BRANCH" --state open --json number --jq '.[0].number // empty')

if head=$(gh api "repos/$REPO/git/ref/heads/$PGO_BRANCH" --jq .object.sha 2> /dev/null); then
	if [[ -n "$number" ]]; then
		# an open pull request: add the commit on top, so edits of a maintainer on the branch stay
		echo "the branch exists at $head with the open pull request #$number: the commit goes on top of it"
		behind=$(gh api "repos/$REPO/compare/main...$head" --jq .behind_by 2> /dev/null || echo unknown)
		if [[ "$behind" != 0 ]]; then
			echo "the branch is behind main ($behind commits): close the pull request to have the next run start again at main"
		fi
	else
		# no open pull request: the branch is a leftover of a merged or closed one and is behind main (a commit on top
		# of it would conflict with the squash merge of the earlier profile). It belongs to the workflow: start again.
		echo "the branch exists at $head without an open pull request: recreated from main"
		gh api -X DELETE "repos/$REPO/git/refs/heads/$PGO_BRANCH"
		head=$(create_branch)
	fi
else
	head=$(create_branch)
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
oid=$(gh api graphql --input "$work/request.json" --jq '.data.createCommitOnBranch.commit.oid // empty') || {
	echo "::error::cannot commit the profile on the branch $PGO_BRANCH (step: commit). If the message says the" \
		"resource is not accessible, a workflow file differs from the default branch and GITHUB_TOKEN may not" \
		"commit on such a branch: set the secret PGO_PR_TOKEN (PGO_TOKEN_KIND=custom), docs/dev/pgo.md" >&2
	exit 1
}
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
