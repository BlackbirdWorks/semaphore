'use strict';

// Shared helper of the JavaScript suites that run against the extras relay (bootstrap-extras.yaml, started by
// integration_tests.sh): it has exporters that write the batches they get to a directory, and a store the tests change
// with extras/publish.sh. A suite has a flag set of its own (extras(set)), with the API key "extras-<set>".

const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');

const WAIT_MS = 30000;
const POLL_MS = 50;
const EXTRAS = path.resolve(__dirname, '..');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// until runs check every POLL_MS until it returns a value that is not undefined, and fails after WAIT_MS.
async function until(what, check) {
  const deadline = Date.now() + WAIT_MS;
  for (;;) {
    const got = await check();
    if (got !== undefined) {
      return got;
    }
    if (Date.now() > deadline) {
      throw new Error(`timed out waiting for ${what}`);
    }
    await sleep(POLL_MS);
  }
}

// extras gives the access of a suite to the extras relay. A missing variable fails the suite.
function extras(set) {
  const relay = process.env.PROVIDER_EXTRAS_URL;
  const dir = process.env.PROVIDER_EXTRAS_DIR;
  if (!relay || !dir) {
    throw new Error('PROVIDER_EXTRAS_URL and PROVIDER_EXTRAS_DIR are required (integration_tests.sh sets them)');
  }
  const key = `extras-${set}`;
  const ops = process.env.PROVIDER_EXTRAS_OPS_URL;
  if (!ops) {
    throw new Error('PROVIDER_EXTRAS_OPS_URL is required (integration_tests.sh sets it)');
  }

  // publish writes a generation of the flag set and waits until the relay serves it: the flag extras_string answers
  // wantString.
  async function publish(file, wantString) {
    execFileSync(path.join(EXTRAS, 'publish.sh'), [path.join(dir, 'store'), set, path.join(EXTRAS, file)]);
    await until(`the relay to serve ${file}`, async () => {
      const res = await fetch(`${relay}/ofrep/v1/evaluate/flags/extras_string`, {
        method: 'POST',
        headers: { 'X-API-Key': key, 'Content-Type': 'application/json' },
        body: JSON.stringify({ context: { targetingKey: 'probe' } }),
      });
      const body = await res.json();
      return body.value === wantString ? true : undefined;
    });
  }

  // eventsOf reads the documents the exporter of that directory ("features" or "tracking") wrote.
  function eventsOf(exporterDir) {
    const full = path.join(dir, exporterDir);
    if (!fs.existsSync(full)) {
      return [];
    }
    return fs
      .readdirSync(full)
      .filter((name) => name.endsWith('.json'))
      .flatMap((name) => fs.readFileSync(path.join(full, name), 'utf8').split('\n').filter(Boolean))
      .map((line) => JSON.parse(line));
  }

  // streamsOpen is the number of change streams the relay reports open for a transport ("websocket" or "sse"): the
  // gauge semaphore_streams_open of its ops port.
  async function streamsOpen(transport) {
    const res = await fetch(`${ops}/metrics`);
    const line = (await res.text()).split('\n').find((l) => l.startsWith(`semaphore_streams_open{transport="${transport}"} `));
    return line === undefined ? 0 : Number(line.split(' ')[1]);
  }

  // streamsOpenReach waits until the relay reports exactly that many streams open for the transport: a change that is
  // published before the stream of a client is registered is not told to that client.
  const streamsOpenReach = (transport, want) =>
    until(`${want} open ${transport} streams`, async () => ((await streamsOpen(transport)) === want ? true : undefined));

  const eventWith = (exporterDir, match) => until(`an event in ${exporterDir}`, async () => eventsOf(exporterDir).find(match));

  return { relay, key, publish, eventsOf, eventWith, streamsOpenReach };
}

module.exports = { extras, sleep, until };
