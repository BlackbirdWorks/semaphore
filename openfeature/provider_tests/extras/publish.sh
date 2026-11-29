#!/usr/bin/env bash
# Publish the next generation of the store of the extras relay: publish.sh <store dir> <set> <flags file>.
# The store has one flag set per name, each served to its own API key "extras-<set>" and each with its own flags, so
# that the suites of the providers (one set each) change their flags without changing the flags of the others.
# The manifest is replaced last and atomically; the relay follows it by polling.
set -euo pipefail

if [[ $# -ne 3 ]]; then
	echo "usage: publish.sh <store dir> <set> <flags file>" >&2
	exit 2
fi

store=$1
set_name=$2
flags=$3
manifest="${store}/manifests/stable.yaml"
mkdir -p "${store}/manifests" "${store}/current"

# one publisher at a time: the generation is read, then written
exec 9>"${store}/.lock"
flock 9

cp "${flags}" "${store}/current/${set_name}.yaml"

generation=1
if [[ -f "${manifest}" ]]; then
	generation=$(($(sed -n 's/^generation: //p' "${manifest}") + 1))
fi

# object copies a file to its content addressed place and prints "<key> <sha256> <size>"
object() {
	local sum
	sum=$(sha256sum "$1" | cut -d' ' -f1)
	local key="objects/sha256/${sum:0:2}/${sum}.yaml"
	mkdir -p "${store}/objects/sha256/${sum:0:2}"
	# written aside and renamed: a relay that reads the object sees the old complete file or the new one
	cp "$1" "${store}/${key}.tmp.$$"
	mv -f "${store}/${key}.tmp.$$" "${store}/${key}"
	echo "${key} ${sum} $(stat -c %s "$1")"
}

entry() {
	read -r key sum size < <(object "$3")
	printf '  - name: %s\n    kind: %s\n    connection: control\n    key: %s\n    format: yaml\n    checksum:\n      algorithm: sha256\n      value: "%s"\n    size: %s\n' \
		"$1" "$2" "${key}" "${sum}" "${size}"
}

flagsets=$(mktemp)
trap 'rm -f "${flagsets}"' EXIT
printf 'apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n' >"${flagsets}"
for current in "${store}"/current/*.yaml; do
	name=$(basename "${current}" .yaml)
	printf '  - name: %s\n    sources:\n      - flags-%s\n    apiKeys:\n      - extras-%s\n' "${name}" "${name}" "${name}" >>"${flagsets}"
done

{
	printf 'apiVersion: semaphore/v1\nkind: Manifest\nchannel: stable\ngeneration: %s\nobjects:\n' "${generation}"
	entry flagsets flagSets "${flagsets}"
	for current in "${store}"/current/*.yaml; do
		name=$(basename "${current}" .yaml)
		entry "flags-${name}" flags "${current}"
	done
} >"${manifest}.tmp"
mv "${manifest}.tmp" "${manifest}"
