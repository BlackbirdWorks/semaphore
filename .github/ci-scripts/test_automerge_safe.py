"""Tests for automerge-safe.py (stdlib unittest; run: task test-ci-scripts)."""
import json
import os
import subprocess
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "automerge-safe.py")

PATCH = {"dependencyName": "a", "updateType": "version-update:semver-patch"}
MINOR = {"dependencyName": "b", "updateType": "version-update:semver-minor"}
MAJOR = {"dependencyName": "c", "updateType": "version-update:semver-major"}


class AutomergeSafe(unittest.TestCase):
    def answer(self, raw):
        env = {"PATH": os.environ["PATH"]}
        if raw is not None:
            env["DEPENDENCIES_JSON"] = raw
        res = subprocess.run([SCRIPT], env=env, capture_output=True, text=True, check=False)
        self.assertEqual(res.returncode, 0)
        return res.stdout.strip()

    def test_patches_and_minors(self):
        self.assertEqual(self.answer(json.dumps([PATCH, MINOR])), "true")

    def test_one_patch(self):
        self.assertEqual(self.answer(json.dumps([PATCH])), "true")

    def test_one_major_in_a_group(self):
        self.assertEqual(self.answer(json.dumps([PATCH, MAJOR, MINOR])), "false")

    def test_a_single_major(self):
        self.assertEqual(self.answer(json.dumps([MAJOR])), "false")

    def test_an_unknown_type(self):
        self.assertEqual(self.answer(json.dumps([PATCH, {"dependencyName": "d", "updateType": "something"}])), "false")

    def test_a_missing_type(self):
        self.assertEqual(self.answer(json.dumps([{"dependencyName": "d"}])), "false")

    def test_an_empty_list(self):
        self.assertEqual(self.answer("[]"), "false")

    def test_not_json(self):
        self.assertEqual(self.answer("not json"), "false")

    def test_not_a_list(self):
        self.assertEqual(self.answer(json.dumps({"updateType": "version-update:semver-patch"})), "false")

    def test_no_variable(self):
        self.assertEqual(self.answer(None), "false")

    def test_a_non_object_entry(self):
        self.assertEqual(self.answer(json.dumps(["version-update:semver-patch"])), "false")


if __name__ == "__main__":
    unittest.main()
