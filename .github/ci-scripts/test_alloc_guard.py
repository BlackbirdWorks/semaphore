"""Tests for alloc_guard.py (stdlib unittest; run: task test-ci-scripts)."""
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "alloc_guard.py")

GUARD = """package a_test

import "testing"

func TestRow_AllocationsBudget(t *testing.T) {
	_ = testing.AllocsPerRun(1, func() {})
}
"""

LOOSE = """package b_test

import "testing"

func TestRowCostsNothing(t *testing.T) {
	_ = testing.AllocsPerRun(1, func() {})
}
"""

VIA_HELPER = """package c_test

import "testing"

func steadyAllocs(f func()) float64 { return testing.AllocsPerRun(1, f) }

func TestRowViaHelper(t *testing.T) {
	_ = steadyAllocs(func() {})
}
"""

VIA_TWO_HELPERS = """package e_test

import "testing"

func measure(f func()) float64 { return testing.AllocsPerRun(1, f) }

func steadyAllocs(f func()) float64 { return measure(f) }

func TestRowViaTwoHelpers(t *testing.T) {
	_ = steadyAllocs(func() {})
}

func TestRowViaTwoHelpers_AllocationsBudget(t *testing.T) {
	_ = steadyAllocs(func() {})
}
"""

COMMENT_ONLY = """package d_test

import "testing"

// TestRowCostsNothing calls testing.AllocsPerRun(1, f) in prose only.
func TestOther(t *testing.T) {}
"""


class AllocGuard(unittest.TestCase):
    def tree(self, files):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        for name, text in files.items():
            path = os.path.join(td.name, name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(text)
        return td.name

    def run_script(self, mode, root):
        return subprocess.run([sys.executable, "-B", SCRIPT, mode, root], capture_output=True, text=True, check=False)

    def test_pkgs_lists_directories_of_guards(self):
        root = self.tree({"a/a_test.go": GUARD, "x/y/z_test.go": GUARD, "d/d_test.go": COMMENT_ONLY})
        res = self.run_script("pkgs", root)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stdout.split(), ["./a", "./x/y"])

    def test_pkgs_fails_without_a_guard(self):
        res = self.run_script("pkgs", self.tree({"d/d_test.go": COMMENT_ONLY}))
        self.assertEqual(res.returncode, 1)

    def test_check_passes_for_guards_and_prose(self):
        res = self.run_script("check", self.tree({"a/a_test.go": GUARD, "d/d_test.go": COMMENT_ONLY}))
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_check_fails_for_a_test_with_another_name(self):
        res = self.run_script("check", self.tree({"b/b_test.go": LOOSE}))
        self.assertEqual(res.returncode, 1)
        self.assertIn("b: TestRowCostsNothing", res.stderr)

    def test_check_fails_for_a_test_that_counts_through_a_helper(self):
        res = self.run_script("check", self.tree({"c/c_test.go": VIA_HELPER}))
        self.assertEqual(res.returncode, 1)
        self.assertIn("c: TestRowViaHelper", res.stderr)

    def test_check_fails_for_a_test_that_counts_through_a_chain_of_helpers(self):
        res = self.run_script("check", self.tree({"e/e_test.go": VIA_TWO_HELPERS}))
        self.assertEqual(res.returncode, 1)
        self.assertIn("e: TestRowViaTwoHelpers\n", res.stderr)
        self.assertNotIn("TestRowViaTwoHelpers_AllocationsBudget", res.stderr)


if __name__ == "__main__":
    unittest.main()
