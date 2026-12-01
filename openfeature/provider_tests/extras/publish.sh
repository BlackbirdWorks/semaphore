#!/usr/bin/env bash
# Write the flags of one flag set into the store of the extras relay: publish.sh <store dir> <set> <flags file>.
# The store has one flag set file per name (flagsets/<set>.yaml), each served to its own API key "extras-<set>" and
# each with its own flag file (flags/<set>.yaml), so that the suites of the providers (one set each) change their
# flags without changing the flags of the others. The relay finds the change by polling.
set -euo pipefail

if [[ $# -ne 3 ]]; then
	echo "usage: publish.sh <store dir> <set> <flags file>" >&2
	exit 2
fi

store=$1
set_name=$2
flags=$3
mkdir -p "${store}/flags" "${store}/flagsets"

# written aside and renamed: a relay that reads a file sees the old complete file or the new one
cp "${flags}" "${store}/flags/${set_name}.yaml.tmp.$$"
mv -f "${store}/flags/${set_name}.yaml.tmp.$$" "${store}/flags/${set_name}.yaml"

printf 'name: %s\napiKeys: [extras-%s]\nflags:\n  - {key: flags/%s.yaml}\n' "${set_name}" "${set_name}" "${set_name}" \
	>"${store}/flagsets/${set_name}.yaml.tmp.$$"
mv -f "${store}/flagsets/${set_name}.yaml.tmp.$$" "${store}/flagsets/${set_name}.yaml"
