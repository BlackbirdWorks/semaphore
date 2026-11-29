"""Helper of the Python OFREP provider suite: the relay (the real binary, a file store), and the readers of the
language neutral files. It mirrors ../js/harness.js (see ../README.md)."""

import hashlib
import json
import os
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

SCENARIOS_DIR = Path(__file__).resolve().parent.parent
PROVIDER_TESTS_DIR = SCENARIOS_DIR.parent
RELAY_BIN = os.environ.get("RELAY_BIN") or str(PROVIDER_TESTS_DIR.parent.parent / "out" / "bin" / "semaphore")

API_KEY = "authorized_token"
READY_TIMEOUT_S = 20
POLL_S = 0.05
START_ATTEMPTS = 3
STOP_TIMEOUT_S = 10

SCENARIO_FIELDS = {
    "name", "flag", "context", "status", "body", "bulk", "absent", "metadata", "absentMetadata", "source", "basis",
}


class RelayExited(Exception):
    """The relay process ended before it was ready (the port was taken between the probe and the bind)."""


def checked_scenarios():
    """The scenarios of scenarios.json; a field this runner does not know is an error."""
    scenarios = json.loads((SCENARIOS_DIR / "scenarios.json").read_text())["scenarios"]
    for scenario in scenarios:
        unknown = set(scenario) - SCENARIO_FIELDS
        if unknown:
            raise ValueError(f"scenario {scenario['name']}: unknown field {sorted(unknown)}")
    return scenarios


def flags_yaml():
    return (SCENARIOS_DIR / "flags.yaml").read_text()


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _entry(name, kind, key, digest, size):
    return (
        f"  - name: {name}\n    kind: {kind}\n    connection: control\n    key: {key}\n    format: yaml\n"
        f'    checksum:\n      algorithm: sha256\n      value: "{digest}"\n    size: {size}\n'
    )


def _write_store(directory, flags):
    """One generation: the flags served to API_KEY."""

    def obj(content):
        data = content.encode()
        digest = hashlib.sha256(data).hexdigest()
        rel = f"objects/sha256/{digest[:2]}/{digest}.yaml"
        target = Path(directory) / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        return rel, digest, len(data)

    flag_sets = (
        "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n  - name: integration\n"
        f"    sources:\n      - integration-flags\n    apiKeys:\n      - {API_KEY}\n"
    )
    manifest = (
        "apiVersion: semaphore/v1\nkind: Manifest\nchannel: stable\ngeneration: 1\nobjects:\n"
        + _entry("flagsets", "flagSets", *obj(flag_sets))
        + _entry("integration-flags", "flags", *obj(flags))
    )
    target = Path(directory) / "manifests" / "stable.yaml"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(manifest)


class Relay:
    """A relay process that serves flags.yaml; stop() ends it, with a kill after STOP_TIMEOUT_S."""

    def __init__(self, process, url, log, work):
        self.process = process
        self.url = url
        self._log = log
        self._work = work

    def log(self):
        return "".join(self._log)

    def stop(self):
        killed = False
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=STOP_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
                killed = True
        self._work.cleanup()
        if killed:
            raise RuntimeError(f"the relay at {self.url} did not exit {STOP_TIMEOUT_S} s after SIGTERM and was killed")


def _start_once(flags):
    port = _free_port()
    work = tempfile.TemporaryDirectory(prefix="ofrep-relay-")
    store = Path(work.name) / "store"
    _write_store(store, flags)
    text = (PROVIDER_TESTS_DIR / "bootstrap.yaml").read_text()
    text = (
        text.replace('address: ":1031"', f'address: "127.0.0.1:{port}"')
        .replace("path: ./openfeature/provider_tests/store", f"path: {store}")
        .replace("pollInterval: 1s", "pollInterval: 1h")
    )
    cfg = Path(work.name) / "bootstrap.yaml"
    cfg.write_text(text)
    process = subprocess.Popen(
        [RELAY_BIN, "--config", str(cfg)], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    log = []
    threading.Thread(target=lambda: log.extend(process.stdout), daemon=True).start()
    relay = Relay(process, f"http://127.0.0.1:{port}", log, work)
    deadline = time.monotonic() + READY_TIMEOUT_S
    while True:
        if process.poll() is not None:
            work.cleanup()
            raise RelayExited(f"relay exited ({process.returncode}): {relay.log()}")
        # /readyz answers for this process only once it logged the address it listens on (another process may hold
        # the port this one failed to bind), and it is still running
        if f'"address":"127.0.0.1:{port}"' in relay.log() and _ready(relay.url) and process.poll() is None:
            return relay
        if time.monotonic() > deadline:
            process.kill()
            process.wait()
            work.cleanup()
            raise TimeoutError(f"relay at {relay.url} not ready: {relay.log()}")
        time.sleep(POLL_S)


def _ready(url):
    import urllib.error
    import urllib.request

    try:
        with urllib.request.urlopen(f"{url}/readyz", timeout=2) as res:
            return res.status == 200
    except (urllib.error.URLError, OSError):
        return False


def start_fixture_relay():
    """Start the relay on a free port, serving flags.yaml to API_KEY."""
    last = None
    for _ in range(START_ATTEMPTS):
        try:
            return _start_once(flags_yaml())
        except RelayExited as err:
            last = err
    raise last
