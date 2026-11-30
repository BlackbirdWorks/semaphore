#!/usr/bin/env python3
"""Find and check the allocation guards (run: task test-alloc-guard, task test-alloc-guard-check).

Rule: a test that counts allocations with testing.AllocsPerRun, directly or through a
helper of its package, is named Test...AllocationsBudget. `task test-alloc-guard` runs
those tests without the race detector, where their figures are exact. A test that counts
allocations under another name would not run there, so `check` fails on it.

    alloc_guard.py pkgs  [ROOT]   print the package directories (./dir) that hold a guard
    alloc_guard.py check [ROOT]   fail when a counting test does not follow the rule
"""
import os
import re
import sys

SUFFIX = "AllocationsBudget"
SKIP_DIRS = {".git", "vendor", "node_modules", "testdata"}
FUNC = re.compile(r"^func (?:\([^)]*\) )?(\w+)\(", re.M)
COUNTS = re.compile(r"\btesting\.AllocsPerRun\(")


def strip_comments(text):
    return re.sub(r"(?m)(^|\s)//.*$", "", text)


def functions(path):
    """Yield (name, body) for each top-level func of a Go file, without comments."""
    with open(path, encoding="utf-8") as handle:
        text = strip_comments(handle.read())
    parts = re.split(r"(?m)^(?=func )", text)
    for part in parts:
        match = FUNC.match(part)
        if match:
            yield match.group(1), part


def packages(root):
    """Map each directory to the list of (name, body) of its test-file functions."""
    found = {}
    for current, dirs, files in os.walk(root):
        dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
        for name in files:
            if name.endswith("_test.go"):
                found.setdefault(current, []).extend(functions(os.path.join(current, name)))
    return found


def is_test(name):
    return name.startswith("Test")


def counting_helpers(funcs):
    """Names of the non-test funcs that count allocations, directly or through another such func."""
    candidates = [(n, b) for n, b in funcs if not is_test(n) and not n.startswith(("Benchmark", "Fuzz"))]
    helpers = {n for n, b in candidates if COUNTS.search(b)}
    grown = True
    while grown:
        grown = False
        for name, body in candidates:
            if name not in helpers and any(re.search(r"\b%s\(" % re.escape(h), body) for h in helpers):
                helpers.add(name)
                grown = True
    return helpers


def guards(root):
    """Return (guard dirs, offending 'dir: TestName' lines)."""
    dirs, bad = set(), []
    for directory, funcs in packages(root).items():
        helpers = counting_helpers(funcs)
        for name, body in funcs:
            if not is_test(name):
                continue
            counts = COUNTS.search(body) or any(re.search(r"\b%s\(" % re.escape(h), body) for h in helpers)
            if name.endswith(SUFFIX):
                dirs.add(directory)
            elif counts:
                bad.append("%s: %s" % (os.path.relpath(directory, root), name))
    return dirs, sorted(bad)


def main(argv):
    if len(argv) < 2 or argv[1] not in ("pkgs", "check"):
        print(__doc__, file=sys.stderr)
        return 2
    root = argv[2] if len(argv) > 2 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
    dirs, bad = guards(root)
    if argv[1] == "pkgs":
        if not dirs:
            print("no allocation guard found", file=sys.stderr)
            return 1
        for directory in sorted(dirs):
            rel = os.path.relpath(directory, root)
            print("." if rel == "." else "./" + rel)
        return 0
    if bad:
        print("these tests count allocations but are not named Test...%s, so task test-alloc-guard skips them:" % SUFFIX, file=sys.stderr)
        for line in bad:
            print("  " + line, file=sys.stderr)
        print("rename them to end in %s (see docs/dev/performance.md#allocation-guard)" % SUFFIX, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
