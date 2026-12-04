#!/usr/bin/env python3
"""Print "true" when every dependency update of a Dependabot pull request is a patch or a minor one, else "false".

The metadata action (dependabot/fetch-metadata) gives the updates as a JSON array in the environment variable
DEPENDENCIES_JSON: one object for each updated dependency, with the field "updateType" ("version-update:semver-patch",
"-minor" or "-major"). A grouped pull request can mix several; one major (or an entry with no known type, or JSON that
cannot be read, or no entry at all) makes the answer "false": the check fails closed.
"""
import json
import os
import sys

SAFE = {"version-update:semver-patch", "version-update:semver-minor"}


def safe(raw):
    try:
        entries = json.loads(raw)
    except (TypeError, ValueError):
        return False
    if not isinstance(entries, list) or not entries:
        return False
    return all(isinstance(entry, dict) and entry.get("updateType") in SAFE for entry in entries)


if __name__ == "__main__":
    sys.stdout.write("true\n" if safe(os.environ.get("DEPENDENCIES_JSON")) else "false\n")
