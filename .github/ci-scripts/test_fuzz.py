"""Tests for fuzz.sh --list (stdlib unittest; run: task test-ci-scripts)."""
import os
import shutil
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "fuzz.sh")


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)


class List(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.root = td.name
        # the script finds the repository from its own place
        self.script = os.path.join(self.root, ".github", "ci-scripts", "fuzz.sh")
        os.makedirs(os.path.dirname(self.script))
        shutil.copy(SCRIPT, self.script)

    def listing(self, *args):
        res = subprocess.run(
            [self.script, "--list", *args],
            env={"PATH": os.environ["PATH"]}, capture_output=True, text=True, check=True,
        )
        return res.stdout.splitlines()

    def test_lists_the_fuzz_packages_of_every_module(self):
        write(os.path.join(self.root, "go.mod"), "module root\n")
        write(os.path.join(self.root, "a", "a_test.go"), "package a\nfunc FuzzA(f *testing.F) {}\n")
        write(os.path.join(self.root, "nested", "go.mod"), "module nested\n")
        write(os.path.join(self.root, "nested", "b", "b_test.go"), "package b\nfunc FuzzB(f *testing.F) {}\n")
        write(os.path.join(self.root, "testdata", "go.mod"), "module skipped\n")
        write(os.path.join(self.root, "testdata", "c_test.go"), "package c\nfunc FuzzC(f *testing.F) {}\n")

        self.assertEqual(self.listing(), ["./ ./a", "./nested/ ./b"])

    def test_modules_given_by_name_are_the_only_ones_listed(self):
        write(os.path.join(self.root, "go.mod"), "module root\n")
        write(os.path.join(self.root, "a", "a_test.go"), "package a\nfunc FuzzA(f *testing.F) {}\n")
        write(os.path.join(self.root, "nested", "go.mod"), "module nested\n")
        write(os.path.join(self.root, "nested", "b", "b_test.go"), "package b\nfunc FuzzB(f *testing.F) {}\n")

        self.assertEqual(self.listing("./nested/"), ["./nested/ ./b"])


if __name__ == "__main__":
    unittest.main()
