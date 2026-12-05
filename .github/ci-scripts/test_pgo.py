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


class Changed(Fixture):
    def changed(self, old, new):
        return run([PGO, "changed", self.write("old", old), self.write("new", new)])

    def test_identical_profile_has_nothing_to_commit(self):
        res = self.changed("same bytes", "same bytes")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stdout.strip(), "changed=false")

    def test_different_profile_is_committed(self):
        res = self.changed("old bytes", "new bytes")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stdout.strip(), "changed=true")

    def test_missing_file_fails(self):
        res = run([PGO, "changed", PROFILE, os.path.join(self.dir, "missing")])
        self.assertEqual(res.stdout.strip(), "changed=true")
        self.assertEqual(run([PGO, "changed", PROFILE]).returncode, 1)

    def test_committed_profile_against_itself(self):
        self.assertEqual(run([PGO, "changed", PROFILE, PROFILE]).stdout.strip(), "changed=false")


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

    def fake_gh(self, branch_exists, open_pr, refs_fail=False, commit_fails=False):
        log = os.path.join(self.dir, "gh.log")
        graphql = os.path.join(self.dir, "graphql.json")
        script = f"""#!/usr/bin/env bash
echo "$*" >> {log}
case "$*" in
  "pr list"*) {'echo 7' if open_pr else 'grep -q "^pr create" ' + log + ' && echo 9 || true'} ;;
  "api repos/o/r/git/ref/heads/main"*) echo {'d' * 40} ;;
  "api repos/o/r/git/refs"*) {'exit 1' if refs_fail else 'true'} ;;
  "api repos/o/r/git/ref/heads/"*) {'echo ' + 'a' * 40 if branch_exists else 'exit 1'} ;;
  "api repos/o/r/compare/"*) echo 3 ;;
  "api graphql"*) {'exit 1;' if commit_fails else ''} while [[ "$1" != --input ]]; do shift; done; cp "$2" {graphql}; echo {'b' * 40} ;;
esac
"""
        path = os.path.join(self.dir, "bin")
        os.makedirs(path)
        self.write("bin/gh", script)
        os.chmod(os.path.join(path, "gh"), 0o755)
        return path, log, graphql

    def open_pr(self, branch_exists, open_pr, kind=None, refs_fail=False, commit_fails=False):
        bindir, log, graphql = self.fake_gh(branch_exists, open_pr, refs_fail, commit_fails)
        body = self.write("body.md", "body\n")
        env = {"PATH": bindir + os.pathsep + os.environ["PATH"], "GH_TOKEN": "x", "REPO": "o/r",
               "BASE_SHA": "c" * 40, "PGO_BRANCH": "automation/pgo-refresh"}
        if kind:
            env["PGO_TOKEN_KIND"] = kind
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
        # main moved since the run started (BASE_SHA is c...): the branch and the commit start at its head now
        self.assertEqual(sent["expectedHeadOid"], "d" * 40)
        self.assertIn("sha=" + "d" * 40, calls)
        self.assertNotIn("sha=" + "c" * 40, calls)
        self.assertEqual(sent["fileChanges"]["additions"][0]["path"], "cmd/relayproxy/default.pgo")
        self.assertIn("pr create", calls)

    def test_new_pull_request_gets_ci_and_auto_merge(self):
        res, calls, _ = self.open_pr(False, False)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("workflow run ci.yml --repo o/r --ref automation/pgo-refresh", calls)
        self.assertIn("pr merge 9 --repo o/r --auto --squash", calls)
        self.assertNotIn("--admin", calls)
        # the pull request exists before CI is started and auto-merge is enabled
        self.assertLess(calls.index("pr create"), calls.index("workflow run"))
        self.assertLess(calls.index("workflow run"), calls.index("pr merge"))

    def test_updated_pull_request_gets_ci_and_auto_merge_again(self):
        res, calls, _ = self.open_pr(True, True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("workflow run ci.yml", calls)
        self.assertIn("pr merge 7 --repo o/r --auto --squash", calls)

    def test_custom_token_starts_ci_itself(self):
        res, calls, _ = self.open_pr(False, False, kind="custom")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("workflow run", calls)
        self.assertIn("pr merge 9 --repo o/r --auto --squash", calls)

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
            self.assertEqual(json.load(handle)["variables"]["input"]["expectedHeadOid"], "d" * 40)

    def test_failed_branch_creation_names_the_step_and_the_token(self):
        res, calls, graphql = self.open_pr(False, False, refs_fail=True)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("::error::cannot create the branch automation/pgo-refresh", res.stderr)
        self.assertIn("PGO_PR_TOKEN", res.stderr)
        self.assertNotIn("graphql", calls)

    def test_failed_commit_names_the_step_and_the_token(self):
        res, calls, _ = self.open_pr(False, False, commit_fails=True)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("::error::cannot commit the profile on the branch automation/pgo-refresh", res.stderr)
        self.assertIn("(step: commit)", res.stderr)
        self.assertIn("PGO_PR_TOKEN", res.stderr)
        self.assertNotIn("pr create", calls)

    def test_open_pull_request_on_a_branch_behind_main_says_so(self):
        res, _, _ = self.open_pr(True, True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("the branch is behind main (3 commits)", res.stdout)

    def test_invalid_profile_is_never_committed(self):
        bindir, log, _ = self.fake_gh(False, False)
        env = {"PATH": bindir + os.pathsep + os.environ["PATH"], "GH_TOKEN": "x", "REPO": "o/r",
               "BASE_SHA": "c" * 40, "PGO_BRANCH": "b"}
        res = run([OPEN_PR, self.write("bad.pgo", "x" * 10000), self.write("body.md", "b")], env=env)
        self.assertNotEqual(res.returncode, 0)
        # validation comes first: gh is not called at all
        self.assertFalse(os.path.exists(log))


class Profile(Fixture):
    """pgo.sh profile with a fake go that records its calls and writes the files that go test and pprof would write."""

    STUB = """#!/usr/bin/env bash
echo "$*" >> "$STUB_LOG"
if [[ "$1" == test ]]; then
  args=("$@")
  for i in "${!args[@]}"; do
    case "${args[$i]}" in
      -cpuprofile) [[ -n "${STUB_NO_PROFILE:-}" ]] || echo prof > "${args[$((i+1))]}" ;;
      -run) [[ "${args[$((i+1))]}" == *"${STUB_FAIL:-NO_SUCH_GROUP}"* ]] && exit 1 ;;
    esac
  done
  if [[ -n "${SEMAPHORE_PGO_PROFILE:-}" && -z "${STUB_NO_PROFILE:-}" && "$*" != *-cpuprofile* ]]; then echo steady > "$SEMAPHORE_PGO_PROFILE"; fi
  echo "env size=$SEMAPHORE_FLEET_SIZE requests=${SEMAPHORE_PGO_REQUESTS:-}" >> "$STUB_LOG"
  echo "env profile=${SEMAPHORE_PGO_PROFILE:-}" >> "$STUB_LOG"
elif [[ "$1 $2" == "tool pprof" ]]; then
  args=("$@")
  for i in "${!args[@]}"; do
    [[ "${args[$i]}" == -output ]] && echo merged > "${args[$((i+1))]}"
  done
fi
exit 0
"""

    def profile(self, **env):
        bindir = os.path.join(self.dir, "bin")
        os.makedirs(bindir)
        self.write("bin/go", self.STUB)
        os.chmod(os.path.join(bindir, "go"), 0o755)
        log = os.path.join(self.dir, "go.log")
        out = os.path.join(self.dir, "new.pgo")
        full = {"PATH": bindir + os.pathsep + os.environ["PATH"], "STUB_LOG": log, "TMPDIR": self.dir}
        full.update(env)
        res = run([PGO, "profile", out], env=full)
        calls = []
        if os.path.exists(log):
            with open(log, encoding="utf-8") as handle:
                calls = handle.read().splitlines()
        return res, calls, out

    def test_every_group_runs_without_race_and_without_pgo(self):
        res, calls, _ = self.profile()
        self.assertEqual(res.returncode, 0, res.stderr)
        tests = [c for c in calls if c.startswith("test ")]
        self.assertEqual(len(tests), 5)
        for call in tests:
            self.assertIn("-pgo=off", call)
            self.assertNotIn("-race", call)
            self.assertIn("./internal/fleet", call)
        patterns = " ".join(tests)
        for name in ("TestFleet_Profile", "TestFleet_FileStore", "Kafka|PubSub",
                     "FailingExporter", "TestE2E_Fleet(S3Store|Events_(S3|SQS|Kinesis)Exporter)"):
            self.assertIn(name, patterns.replace("'", ""))
        # only the group that needs the emulator has the docker tag; the steady test has the pgo tag
        self.assertEqual(sum("-tags=docker" in c for c in tests), 1)
        self.assertEqual(sum("-tags=pgo" in c for c in tests), 1)

    def test_every_group_writes_its_own_profile(self):
        res, calls, _ = self.profile()
        self.assertEqual(res.returncode, 0, res.stderr)
        profiles = [c.split("-cpuprofile ")[1].split()[0] for c in calls if "-cpuprofile" in c]
        # the steady test starts its own CPU profile: go test cannot profile it as well
        self.assertEqual(len(profiles), 4)
        self.assertEqual(len(set(profiles)), 4)

    def test_size_is_full_unless_set(self):
        _, calls, _ = self.profile()
        self.assertIn("env size=full requests=2000000", calls)
        _, calls, _ = self.profile_again(PGO_SIZE="small", PGO_REQUESTS="1000")
        self.assertIn("env size=small requests=1000", calls)

    def profile_again(self, **env):
        self.setUp()
        return self.profile(**env)

    def test_merge_has_every_group_and_the_output_is_written(self):
        res, calls, out = self.profile()
        self.assertEqual(res.returncode, 0, res.stderr)
        merges = [c for c in calls if c.startswith("tool pprof -proto") and c.endswith("")
                  and "-output " + out in c]
        self.assertEqual(len(merges), 1)
        for name in ("steady", "stores", "exporters", "failing", "docker"):
            self.assertIn(name + ".relay.pb.gz", merges[0])
        self.assertTrue(os.path.exists(out))

    def test_samples_are_filtered_to_the_relay(self):
        _, calls, _ = self.profile()
        filtered = [c for c in calls if c.startswith("tool pprof -proto") and "-focus=" in c]
        self.assertEqual(len(filtered), 5)
        self.assertEqual(sum("-ignore=" in c for c in filtered), 4)
        self.assertTrue(all("RawVariation" in c for c in filtered))

    def test_profiles_are_kept_when_a_directory_is_given(self):
        keep = os.path.join(self.dir, "groups")
        res, _, _ = self.profile(PGO_PROFILE_DIR=keep)
        self.assertEqual(res.returncode, 0, res.stderr)
        names = sorted(os.listdir(keep))
        for name in ("steady", "stores", "exporters", "failing", "docker"):
            self.assertIn(name + ".pprof", names)
            self.assertIn(name + ".relay.pb.gz", names)

    def test_a_relative_directory_reaches_go_test_as_an_absolute_path(self):
        # the weekly run sets PGO_PROFILE_DIR=out/pgo/groups: a test binary runs in its package directory, where a
        # relative path names nothing
        keep = os.path.join(self.dir, "groups")
        res, calls, _ = self.profile(PGO_PROFILE_DIR=os.path.relpath(keep, ROOT))
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(sorted(c for c in calls if c.startswith("env profile=") and not os.path.isabs(c[len("env profile="):])), [])
        self.assertEqual(len([c for c in calls if c.startswith("env profile=" + keep + "/")]), 5)
        for call in (c for c in calls if c.startswith("test ")):
            for word in call.split():
                self.assertFalse(word.startswith("../") or word.startswith("out/"), call)
        self.assertTrue(os.path.exists(os.path.join(keep, "steady.relay.pb.gz")))

    def test_a_failing_group_fails_the_command(self):
        res, calls, out = self.profile(STUB_FAIL="Kafka")
        self.assertNotEqual(res.returncode, 0)
        # no merge, no output, and the groups after it did not run
        self.assertFalse(any("-output " + out in c for c in calls))
        self.assertFalse(os.path.exists(out))
        self.assertFalse(any("FailingExporter" in c for c in calls if c.startswith("test ")))

    def test_a_missing_profile_file_fails_the_command(self):
        res, calls, out = self.profile(STUB_NO_PROFILE="1")
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("wrote no CPU profile", res.stderr)
        self.assertFalse(os.path.exists(out))


class Body(Fixture):
    def body(self, **env):
        out = os.path.join(self.dir, "pgo")
        os.makedirs(out)
        self.write("pgo/top.txt", "Showing nodes accounting for 1s\n  0.5s evaluate\n")
        self.write("pgo/overlap.txt", "overlap 28/30 functions of the top 30\nshare 0.93\n")
        return run([BODY, out], env=env)

    def test_body_is_short_and_has_the_facts(self):
        res = self.body(PGO_COMMIT="c" * 40, PGO_DATE="2026-11-30")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertLess(len(res.stdout), 4000)
        for text in ("Date: 2026-11-30", "Commit profiled: " + "c" * 40, "fleet tests at full size", "TestFleet_Profile", "TestFleet_FileStore",
                     "FailingExporter", "TestE2E_FleetS3Store",
                     "0.5s evaluate", "share 0.93", "information only", "50 minutes"):
            self.assertIn(text, res.stdout)
        self.assertNotIn("benchstat", res.stdout.replace("`task pgo-bench", ""))
        self.assertIn("dispatching `ci.yml`", res.stdout)
        self.assertIn("enables auto-merge", res.stdout)
        self.assertTrue(res.stdout.rstrip().endswith("Part of #84"))

    def test_body_needs_the_commit(self):
        env = {k: v for k, v in os.environ.items() if k != "PGO_COMMIT"}
        out = os.path.join(self.dir, "pgo")
        os.makedirs(out)
        res = subprocess.run([BODY, out], env=env, capture_output=True, text=True, check=False)
        self.assertNotEqual(res.returncode, 0)


WORKFLOW = os.path.join(ROOT, ".github", "workflows", "pgo.yml")


def artifact_path(text, action, job_marker):
    """The path of the first step with the action after job_marker, without a trailing slash."""
    start = text.index(job_marker)
    step = text.index("uses: actions/" + action, start)
    path = text.index("path:", step)
    return text[path:].split("\n", 1)[0].split(":", 1)[1].strip().rstrip("/")


class WorkflowArtifactPaths(unittest.TestCase):
    """The artifact pgo is uploaded from out/pgo/, so the root of the artifact is the content of that directory: the
    job that opens the pull request must download it to the same directory, where the script reads it."""

    def setUp(self):
        with open(WORKFLOW, encoding="utf-8") as handle:
            self.text = handle.read()

    def test_download_path_is_the_upload_path(self):
        upload = artifact_path(self.text, "upload-artifact", "\n  profile:")
        download = artifact_path(self.text, "download-artifact", "\n  open-pr:")
        self.assertEqual(upload, download)

    def test_script_reads_files_under_the_download_path(self):
        download = artifact_path(self.text, "download-artifact", "\n  open-pr:")
        self.assertIn("pgo-open-pr.sh %s/new.pgo %s/pr-body.md" % (download, download), self.text)


if __name__ == "__main__":
    unittest.main()
