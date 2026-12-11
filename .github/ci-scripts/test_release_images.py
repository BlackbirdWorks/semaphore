"""Tests for release-images.sh (stdlib unittest; run: task test-ci-scripts)."""
import json
import os
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "release-images.sh")
DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64


def image(name, digest):
    return {"name": name, "type": "Docker Image", "extra": {"ID": "x", "Digest": digest}}


class ReleaseImages(unittest.TestCase):
    def run_script(self, artifacts):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "artifacts.json")
            with open(path, "w", encoding="utf-8") as handle:
                json.dump(artifacts, handle)
            return subprocess.run(
                [SCRIPT, path], capture_output=True, text=True, check=False,
                env={"PATH": os.environ["PATH"]},
            )

    def test_tags_of_one_build_collapse_to_one_entry(self):
        res = self.run_script([
            image("ghcr.io/o/app:v1.0.0", DIGEST_A),
            image("ghcr.io/o/app:latest", DIGEST_A),
            {"name": "app.tar.gz", "type": "Archive", "extra": {}},
        ])
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(json.loads(res.stdout), [{"digest": DIGEST_A, "name": "ghcr.io/o/app"}])

    def test_several_images_and_variants(self):
        res = self.run_script([
            image("ghcr.io/o/app:v1.0.0", DIGEST_A),
            image("ghcr.io/o/app:v1.0.0-fips", DIGEST_B),
            image("ghcr.io/o/cli:v1.0.0", DIGEST_A),
            image("localhost:5000/o/reg:v1", DIGEST_B),
        ])
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(
            json.loads(res.stdout),
            [
                {"digest": DIGEST_A, "name": "ghcr.io/o/app"},
                {"digest": DIGEST_A, "name": "ghcr.io/o/cli"},
                {"digest": DIGEST_B, "name": "ghcr.io/o/app"},
                {"digest": DIGEST_B, "name": "localhost:5000/o/reg"},
            ],
        )

    def test_no_image_fails(self):
        res = self.run_script([{"name": "app.tar.gz", "type": "Archive", "extra": {}}])
        self.assertNotEqual(res.returncode, 0)

    def test_missing_or_malformed_digest_fails(self):
        for digest in ("", "sha256:abc", "latest", DIGEST_A + "\n", DIGEST_A + " ", " " + DIGEST_A, DIGEST_A + "0", DIGEST_A.upper()):
            with self.subTest(digest=digest):
                res = self.run_script([image("ghcr.io/o/app:v1", digest)])
                self.assertNotEqual(res.returncode, 0)

    def test_usage(self):
        res = subprocess.run([SCRIPT], capture_output=True, text=True, check=False)
        self.assertEqual(res.returncode, 2)


if __name__ == "__main__":
    unittest.main()
