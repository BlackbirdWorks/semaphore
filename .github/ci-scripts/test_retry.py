"""Tests for retry.sh (stdlib unittest; run: task test-ci-scripts)."""
import os
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "retry.sh")


class Retry(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.counter = os.path.join(td.name, "count")
        # succeeds from the Nth call on; a call counts one line in the counter file
        self.flaky = os.path.join(td.name, "flaky.sh")
        with open(self.flaky, "w", encoding="utf-8") as handle:
            handle.write(
                '#!/usr/bin/env bash\n'
                'echo x >> "$1"\n'
                '[[ $(wc -l < "$1") -ge $2 ]]\n'
            )
        os.chmod(self.flaky, 0o755)

    def run_retry(self, attempts, succeed_at):
        env = {"PATH": os.environ["PATH"], "RETRY_PAUSE": "0"}
        res = subprocess.run(
            [SCRIPT, str(attempts), self.flaky, self.counter, str(succeed_at)],
            env=env, capture_output=True, text=True, check=False,
        )
        with open(self.counter, encoding="utf-8") as handle:
            calls = len(handle.read().splitlines())
        return res, calls

    def test_success_on_the_first_attempt_runs_once(self):
        res, calls = self.run_retry(3, 1)
        self.assertEqual((res.returncode, calls), (0, 1))

    def test_success_after_failures_stops_there(self):
        res, calls = self.run_retry(3, 3)
        self.assertEqual((res.returncode, calls), (0, 3))
        self.assertIn("attempt 1 of 3 failed", res.stderr)

    def test_persistent_failure_returns_the_status_of_the_last_attempt(self):
        res, calls = self.run_retry(2, 99)
        self.assertEqual((res.returncode, calls), (1, 2))

    def test_usage_error(self):
        res = subprocess.run([SCRIPT, "0", "true"], capture_output=True, text=True, check=False)
        self.assertEqual(res.returncode, 2)
        self.assertIn("usage", res.stderr)


if __name__ == "__main__":
    unittest.main()
