#!/usr/bin/env bash
# Run a command up to N times, for tool downloads (npm ci, go mod download) that fail on a dropped connection.
# Usage: retry.sh <attempts> <command> [args...]
# The command sees the number of its attempt in RETRY_ATTEMPT (1 for the first run).
# The pause before attempt k+1 is k * RETRY_PAUSE seconds (default 5). The exit status is the one of the last attempt.
set -uo pipefail

if [[ $# -lt 2 || ! "$1" =~ ^[1-9][0-9]*$ ]]; then
	echo "usage: retry.sh <attempts> <command> [args...]" >&2
	exit 2
fi

attempts=$1
shift
pause=${RETRY_PAUSE:-5}

for ((i = 1; i <= attempts; i++)); do
	RETRY_ATTEMPT=$i "$@"
	status=$?
	if [[ $status -eq 0 ]]; then
		exit 0
	fi
	if ((i < attempts)); then
		echo "retry.sh: attempt $i of $attempts failed with status $status: $*" >&2
		sleep $((i * pause))
	fi
done
exit "$status"
