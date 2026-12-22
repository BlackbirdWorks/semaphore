"""Helper of the Python OFREP provider suite: the relay (the real binary, a file store), and the readers of the
language neutral files. It mirrors ../js/harness.js (see ../README.md)."""

import json
import os
import shutil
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


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _copy_store(directory):
    """One generation: the fixture store, committed under ../store (the flags of flags.yaml served to API_KEY)."""
    shutil.copytree(SCENARIOS_DIR / "store", directory)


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


def _start_once():
    port = _free_port()
    ops_port = _free_port()
    work = tempfile.TemporaryDirectory(prefix="ofrep-relay-")
    store = Path(work.name) / "store"
    _copy_store(store)
    text = (PROVIDER_TESTS_DIR / "bootstrap.yaml").read_text()
    text = (
        text.replace('address: ":1031"', f'address: "127.0.0.1:{port}"')
        .replace('address: ":2031"', f'address: "127.0.0.1:{ops_port}"')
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
        # /readyz (served by the ops listener) answers for this process only once it logged the addresses it listens on
        # (another process may hold the port this one failed to bind), and it is still running
        log_text = relay.log()
        listening = f'"address":"127.0.0.1:{port}"' in log_text and f'"address":"127.0.0.1:{ops_port}"' in log_text
        if listening and _ready(f"http://127.0.0.1:{ops_port}") and process.poll() is None:
            return relay
        if time.monotonic() > deadline:
            process.kill()
            process.wait()
            work.cleanup()
            raise TimeoutError(f"relay at {relay.url} not ready: {relay.log()}")
        time.sleep(POLL_S)


def _ready(url):
    import http.client
    from urllib.parse import urlsplit

    parsed = urlsplit(url)
    if parsed.scheme != "http" or not parsed.hostname:
        return False
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=2)
    try:
        conn.request("GET", "/readyz")
        return conn.getresponse().status == 200
    except (http.client.HTTPException, OSError):
        return False
    finally:
        conn.close()


def start_fixture_relay():
    """Start the relay on a free port, serving flags.yaml to API_KEY."""
    last = None
    for _ in range(START_ATTEMPTS):
        try:
            return _start_once()
        except RelayExited as err:
            last = err
    raise last
