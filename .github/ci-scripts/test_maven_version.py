"""Tests for maven-version.sh (stdlib unittest; run: task test-ci-scripts)."""
import os
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "maven-version.sh")


class MavenVersion(unittest.TestCase):
    def run_with(self, first_line):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        fake = os.path.join(td.name, "mvn")
        with open(fake, "w", encoding="utf-8") as handle:
            handle.write("#!/usr/bin/env bash\nprintf '%s\\n' \"$FIRST_LINE\"\necho 'Java version: 21'\n")
        os.chmod(fake, 0o755)
        env = {"PATH": os.environ["PATH"], "FIRST_LINE": first_line}
        return subprocess.run([SCRIPT, fake], env=env, capture_output=True, text=True, check=False)

    def test_plain_output(self):
        res = self.run_with("Apache Maven 3.9.11 (abc)")
        self.assertEqual((res.returncode, res.stdout.strip()), (0, "3.9"))

    def test_coloured_output(self):
        res = self.run_with("\x1b[1mApache Maven 3.9.11\x1b[m (abc)")
        self.assertEqual((res.returncode, res.stdout.strip()), (0, "3.9"))

    def test_a_two_digit_minor(self):
        res = self.run_with("Apache Maven 3.10.0")
        self.assertEqual((res.returncode, res.stdout.strip()), (0, "3.10"))

    def test_an_older_version_is_read_as_it_is(self):
        res = self.run_with("Apache Maven 3.8.2")
        self.assertEqual((res.returncode, res.stdout.strip()), (0, "3.8"))

    def test_no_version_fails(self):
        res = self.run_with("something else")
        self.assertEqual((res.returncode, res.stdout.strip()), (1, ""))


if __name__ == "__main__":
    unittest.main()
