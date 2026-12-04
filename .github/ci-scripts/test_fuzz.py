"""Tests for fuzz.sh --list (stdlib unittest; run: task test-ci-scripts)."""
import os
import subprocess
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "fuzz.sh")
# the modules of the repository, as the Taskfile spells them (ALL_GO_MOD_DIRS)
MODULES = ["./", "./openfeature/provider_tests/go-integration-tests/"]


def listing(*args):
    res = subprocess.run(
        [SCRIPT, "--list", *args],
        env={"PATH": os.environ["PATH"]}, capture_output=True, text=True, check=True,
    )
    return res.stdout.splitlines()


class List(unittest.TestCase):
    def test_without_modules_lists_every_module_of_the_repository(self):
        self.assertEqual(listing(), listing(*MODULES))

    def test_lists_the_packages_that_hold_fuzz_targets(self):
        self.assertIn("./ ./internal/relay/handler/semaphore", listing())


if __name__ == "__main__":
    unittest.main()
