#!/usr/bin/env bash
# Print "major.minor" of the Maven in the PATH (or of the command given), e.g. 3.9. Maven may colour its output: the
# escape sequences are removed before the version is read. Exit status 1 when no version is found.
# Usage: maven-version.sh [mvn command]
set -uo pipefail

mvn_cmd=${1:-mvn}
esc=$(printf '\033')

first=$("${mvn_cmd}" -B -v 2>/dev/null | sed "s/${esc}\\[[0-9;]*[A-Za-z]//g" | sed -n '1p')
version=$(sed -n 's/^Apache Maven \([0-9][0-9]*\.[0-9][0-9]*\).*/\1/p' <<<"${first}")

if [[ -z "${version}" ]]; then
	echo "maven-version.sh: no Apache Maven version in '${first}'" >&2
	exit 1
fi

echo "${version}"
