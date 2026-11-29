"""Tests for pgo.sh, pgo-open-pr.sh and pgo-pr-body.sh (stdlib unittest; run: task test-ci-scripts)."""
import base64
import json
import os
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
PGO = os.path.join(HERE, "pgo.sh")
OPEN_PR = os.path.join(HERE, "pgo-open-pr.sh")
BODY = os.path.join(HERE, "pgo-pr-body.sh")
PROFILE = os.path.join(ROOT, "cmd", "relayproxy", "default.pgo")

IMPROVED = """### pkg
        │     off     │                 new                 │
        │   sec/op    │   sec/op     vs base                │
X-1       1.006µ ± 0%   0.906µ ± 0%  -10.00% (p=0.000 n=10)
Y-1       505.5n ± 1%   505.5n ± 1%        ~ (p=1.000 n=10)
geomean   712.9n        676.6n        -5.09%
"""
SLOWER = IMPROVED.replace("-10.00%", "+19.89%")
SMALL = IMPROVED.replace("-10.00%", "+2.00%")
ZERO_BASE = IMPROVED.replace("sec/op", "allocs/op").replace("-10.00%", "?")
ALLOCS = IMPROVED.replace("sec/op", "allocs/op").replace("-10.00%", "+50.00%")


def run(args, env=None, **kw):
    full = dict(os.environ)
    full.update(env or {})
    return subprocess.run(args, env=full, capture_output=True, text=True, check=False, **kw)


class Fixture(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.dir = td.name

    def write(self, name, text):
        path = os.path.join(self.dir, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(text)
        return path


class Regressions(Fixture):
    def regressions(self, *texts):
        files = [self.write("t%d.txt" % i, t) for i, t in enumerate(texts)]
        return run([PGO, "regressions", *files])

    def test_improvement_passes(self):
        self.assertEqual(self.regressions(IMPROVED).returncode, 0)

    def test_slowdown_fails(self):
        self.assertEqual(self.regressions(SLOWER).returncode, 1)

    def test_allocation_increase_fails(self):
        self.assertEqual(self.regressions(ALLOCS).returncode, 1)

    def test_increase_from_zero_fails(self):
        # benchstat prints ? instead of a percentage when the baseline is zero
        self.assertEqual(self.regressions(ZERO_BASE).returncode, 1)

    def test_below_threshold_passes(self):
        self.assertEqual(self.regressions(SMALL).returncode, 0)

    def test_one_bad_file_fails(self):
        self.assertEqual(self.regressions(IMPROVED, SLOWER).returncode, 1)

    def test_unknown_is_not_ok(self):
        # fail safe: empty, garbage and missing tables must never read as "no regression"
        for text in ("", "garbage\n", "### pkg\nno rows here\n"):
            self.assertEqual(self.regressions(text).returncode, 2, repr(text))
        self.assertNotEqual(run([PGO, "regressions", os.path.join(self.dir, "missing")]).returncode, 0)


class Validate(Fixture):
    def test_committed_profile_is_valid(self):
        self.assertEqual(run([PGO, "validate", PROFILE]).returncode, 0)

    def test_rejects_bad_files(self):
        self.assertNotEqual(run([PGO, "validate", self.write("tiny", "x")]).returncode, 0)
        self.assertNotEqual(run([PGO, "validate", self.write("junk", "x" * 10000)]).returncode, 0)
        self.assertNotEqual(run([PGO, "validate", PROFILE], env={"PGO_PROFILE_MAX_BYTES": "1000"}).returncode, 0)
        self.assertNotEqual(run([PGO, "validate", self.dir]).returncode, 0)


class Overlap(Fixture):
    def test_same_profile_shares_everything(self):
        res = run([PGO, "overlap", PROFILE, PROFILE, "30"])
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("share 1.00", res.stdout)

    def test_unparsable_profile_fails(self):
        res = run([PGO, "overlap", PROFILE, self.write("junk", "x" * 10000), "30"])
        self.assertNotEqual(res.returncode, 0)


class OpenPR(Fixture):
    """pgo-open-pr.sh against a fake gh that records its requests."""

    def fake_gh(self, branch_exists, open_pr):
        log = os.path.join(self.dir, "gh.log")
        graphql = os.path.join(self.dir, "graphql.json")
        script = f"""#!/usr/bin/env bash
echo "$*" >> {log}
case "$*" in
  "pr list"*) {'echo 7' if open_pr else 'true'} ;;
  "api repos/o/r/git/ref/heads/"*) {'echo ' + 'a' * 40 if branch_exists else 'exit 1'} ;;
  "api graphql"*) while [[ "$1" != --input ]]; do shift; done; cp "$2" {graphql}; echo {'b' * 40} ;;
esac
"""
        path = os.path.join(self.dir, "bin")
        os.makedirs(path)
        self.write("bin/gh", script)
        os.chmod(os.path.join(path, "gh"), 0o755)
        return path, log, graphql

    def open_pr(self, branch_exists, open_pr):
        bindir, log, graphql = self.fake_gh(branch_exists, open_pr)
        body = self.write("body.md", "body\n")
        env = {"PATH": bindir + os.pathsep + os.environ["PATH"], "GH_TOKEN": "x", "REPO": "o/r",
               "BASE_SHA": "c" * 40, "PGO_BRANCH": "automation/pgo-refresh"}
        res = run([OPEN_PR, PROFILE, body], env=env)
        with open(log, encoding="utf-8") as handle:
            calls = handle.read() if os.path.exists(log) else ""
        return res, calls, graphql

    def test_commit_carries_the_whole_profile(self):
        # the profile is larger than one command line argument (128 KB) can hold in base64
        res, calls, graphql = self.open_pr(False, False)
        self.assertEqual(res.returncode, 0, res.stderr)
        with open(graphql, encoding="utf-8") as handle:
            sent = json.load(handle)["variables"]["input"]
        with open(PROFILE, "rb") as handle:
            self.assertEqual(base64.b64decode(sent["fileChanges"]["additions"][0]["contents"]), handle.read())
        self.assertEqual(sent["expectedHeadOid"], "c" * 40)
        self.assertEqual(sent["fileChanges"]["additions"][0]["path"], "cmd/relayproxy/default.pgo")
        self.assertIn("pr create", calls)

    def test_open_pull_request_keeps_the_branch_and_is_updated(self):
        res, calls, graphql = self.open_pr(True, True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("DELETE", calls)
        self.assertIn("pr edit 7", calls)
        self.assertNotIn("pr create", calls)
        with open(graphql, encoding="utf-8") as handle:
            self.assertEqual(json.load(handle)["variables"]["input"]["expectedHeadOid"], "a" * 40)

    def test_leftover_branch_without_pull_request_is_recreated(self):
        res, calls, graphql = self.open_pr(True, False)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("-X DELETE repos/o/r/git/refs/heads/automation/pgo-refresh", calls)
        with open(graphql, encoding="utf-8") as handle:
            self.assertEqual(json.load(handle)["variables"]["input"]["expectedHeadOid"], "c" * 40)

    def test_invalid_profile_is_never_committed(self):
        bindir, log, _ = self.fake_gh(False, False)
        env = {"PATH": bindir + os.pathsep + os.environ["PATH"], "GH_TOKEN": "x", "REPO": "o/r",
               "BASE_SHA": "c" * 40, "PGO_BRANCH": "b"}
        res = run([OPEN_PR, self.write("bad.pgo", "x" * 10000), self.write("body.md", "b")], env=env)
        self.assertNotEqual(res.returncode, 0)
        # validation comes first: gh is not called at all
        self.assertFalse(os.path.exists(log))


class Body(Fixture):
    def test_body_states_the_manual_merge_and_stays_under_the_limit(self):
        out = os.path.join(self.dir, "pgo")
        bench = os.path.join(self.dir, "pgo-bench")
        os.makedirs(out)
        os.makedirs(bench)
        for name in ("decision.txt", "overlap.txt"):
            self.write("pgo/" + name, "x\n")
        self.write("pgo-bench/tables.txt", "row\n" * 100000)
        self.write("pgo-bench/last-vs-previous.txt", "row\n" * 100000)
        res = run([BODY, out])
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertLess(len(res.stdout), 65536)
        self.assertIn("close\nand reopen it to start the required `ci-ok` check", res.stdout)
        self.assertIn("never merges, approves or enables\nauto-merge", res.stdout)
        self.assertTrue(res.stdout.rstrip().endswith("Part of #84"))


if __name__ == "__main__":
    unittest.main()
