'use strict';

// Shared helper of the JavaScript OFREP provider suites: the relay (the real binary, a file store, one process per
// relay), the store the sequences publish to, and the readers of the language neutral files. The step types of
// sequences.json are listed in ../README.md. A runner of another language mirrors this file.

const { spawn } = require('node:child_process');
const crypto = require('node:crypto');
const fs = require('node:fs');
const http = require('node:http');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');

const SCENARIOS_DIR = path.resolve(__dirname, '..');
const PROVIDER_TESTS_DIR = path.resolve(SCENARIOS_DIR, '..');
const RELAY_BIN = process.env.RELAY_BIN || path.resolve(PROVIDER_TESTS_DIR, '..', '..', 'out', 'bin', 'semaphore');

const API_KEY = 'authorized_token';
const READY_TIMEOUT_MS = 20000;
const POLL_MS = 50;
const START_ATTEMPTS = 3;
const SYNC_TIMEOUT_MS = 15000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const readJSON = (name) => JSON.parse(fs.readFileSync(path.join(SCENARIOS_DIR, name), 'utf8'));

const loadScenarios = () => readJSON('scenarios.json').scenarios;
const loadSequences = () => readJSON('sequences.json');
const loadFlagsYAML = () => fs.readFileSync(path.join(SCENARIOS_DIR, 'flags.yaml'), 'utf8');

// waitUntil runs check every POLL_MS until it returns without throwing, and rethrows the last failure after the bound.
async function waitUntil(check, timeoutMs = SYNC_TIMEOUT_MS) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      return await check();
    } catch (err) {
      if (Date.now() > deadline) {
        throw err;
      }
    }
    await sleep(POLL_MS);
  }
}

// freePort asks the kernel for a port (the relay refuses port 0 in its configuration).
function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
  });
}

const objectEntry = (name, kind, key, sum, size) =>
  `  - name: ${name}\n    kind: ${kind}\n    connection: control\n    key: ${key}\n    format: yaml\n` +
  `    checksum:\n      algorithm: sha256\n      value: "${sum}"\n    size: ${size}\n`;

// LiveStore is a file store that publishes generations: flag sets, each serving one named flag document.
class LiveStore {
  constructor(documents) {
    this.documents = documents;
    this.dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ofrep-store-'));
    this.generation = 0;
  }

  object(content) {
    const sum = crypto.createHash('sha256').update(content).digest('hex');
    const rel = `objects/sha256/${sum.slice(0, 2)}/${sum}.yaml`;
    const full = path.join(this.dir, rel);
    fs.mkdirSync(path.dirname(full), { recursive: true });
    fs.writeFileSync(full, content);
    return [rel, sum, Buffer.byteLength(content)];
  }

  // publish writes the next generation; the manifest is replaced last and atomically.
  publish(sets) {
    this.generation += 1;
    let flagSets = 'apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n';
    let documents = '';
    for (const set of sets) {
      flagSets += `  - name: ${set.name}\n    sources:\n      - flags-${set.name}\n`;
      if (set.keys.length > 0) {
        flagSets += `    apiKeys:\n${set.keys.map((key) => `      - ${key}\n`).join('')}`;
      }
      const content = this.documents[set.document];
      if (content === undefined) {
        throw new Error(`unknown flag document ${set.document}`);
      }
      const [key, sum, size] = this.object(content);
      documents += objectEntry(`flags-${set.name}`, 'flags', key, sum, size);
    }
    const [key, sum, size] = this.object(flagSets);
    const created = new Date(Date.UTC(2026, 0, 1, 0, this.generation)).toISOString().replace('.000Z', 'Z');
    const manifest =
      `apiVersion: semaphore/v1\nkind: Manifest\nchannel: stable\ngeneration: ${this.generation}\n` +
      `createdAt: ${created}\nobjects:\n${objectEntry('flagsets', 'flagSets', key, sum, size)}${documents}`;
    const target = path.join(this.dir, 'manifests', 'stable.yaml');
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.writeFileSync(`${target}.tmp`, manifest);
    fs.renameSync(`${target}.tmp`, target);
  }

  close() {
    fs.rmSync(this.dir, { recursive: true, force: true });
  }
}

function bootstrapText(port, store, opts) {
  let text = fs.readFileSync(path.join(PROVIDER_TESTS_DIR, 'bootstrap.yaml'), 'utf8');
  text = text
    .replace('address: ":1031"', `address: "127.0.0.1:${port}"`)
    .replace('path: ./openfeature/provider_tests/store', `path: ${store.dir}`)
    .replace('pollInterval: 1s', `pollInterval: ${opts.poll || '1s'}`);
  if (opts.stream || opts.streamBaseUrl) {
    // the base URL a client is told to open the stream at: the relay itself, or the balancer in front of it
    const baseUrl = opts.streamBaseUrl || `http://127.0.0.1:${port}`;
    text = text.replace('server:\n', `server:\n  ofrepEventStream: {baseUrl: "${baseUrl}", inactivityDelaySec: 120}\n`);
  }
  if (opts.adminKeys && opts.adminKeys.length > 0) {
    text += `auth:\n  adminKeys: [${opts.adminKeys.join(', ')}]\n`;
  }
  return text;
}

async function isReady(url) {
  try {
    const res = await fetch(`${url}/readyz`);
    return res.status === 200;
  } catch {
    return false;
  }
}

// startOnce spawns one relay on a free port and resolves once /readyz answers 200; it rejects when the process
// exits first (the port was taken between the probe and the bind).
async function startOnce(store, opts) {
  const port = await freePort();
  const cfgDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ofrep-relay-'));
  const cfg = path.join(cfgDir, 'bootstrap.yaml');
  fs.writeFileSync(cfg, bootstrapText(port, store, opts));
  const child = spawn(RELAY_BIN, ['--config', cfg], { stdio: ['ignore', 'pipe', 'pipe'] });
  let log = '';
  const exited = new Promise((resolve) => child.once('exit', (code) => resolve(code)));
  let exitCode;
  exited.then((code) => {
    exitCode = code === null ? 'signal' : code;
  });
  child.stdout.on('data', (chunk) => { log += chunk; });
  child.stderr.on('data', (chunk) => { log += chunk; });
  const url = `http://127.0.0.1:${port}`;
  const stop = async () => {
    if (exitCode === undefined) {
      child.kill('SIGTERM');
    }
    await exited;
    fs.rmSync(cfgDir, { recursive: true, force: true });
  };
  try {
    await waitUntil(async () => {
      if (exitCode !== undefined) {
        throw Object.assign(new Error(`relay exited (${exitCode}): ${log}`), { fatal: true });
      }
      if (!(await isReady(url))) {
        throw new Error(`relay at ${url} is not ready: ${log}`);
      }
    }, READY_TIMEOUT_MS);
  } catch (err) {
    await stop();
    throw err;
  }
  return { url, stop };
}

// startRelay starts a relay that follows the store: opts.poll (manifest poll interval), opts.stream (advertise its
// own flag change stream), opts.adminKeys.
async function startRelay(store, opts = {}) {
  let lastErr;
  for (let attempt = 0; attempt < START_ATTEMPTS; attempt += 1) {
    try {
      return await startOnce(store, opts);
    } catch (err) {
      if (!err.fatal) {
        throw err;
      }
      lastErr = err;
    }
  }
  throw lastErr;
}

const STREAM_PATH = '/stream/v1/sse/flag/change';

// startBalancer listens on a free port and forwards every request to the relay that routeOf(path) returns (a
// function from the URL path to a base URL, set once the relays are up). It streams the response, so the change
// stream passes through.
async function startBalancer() {
  const route = { to: () => { throw new Error('the balancer has no route yet'); } };
  const server = http.createServer((req, res) => {
    const target = new URL(route.to(req.url.split('?')[0]));
    const upstream = http.request(
      { host: target.hostname, port: target.port, path: req.url, method: req.method, headers: req.headers },
      (answer) => {
        res.writeHead(answer.statusCode, answer.headers);
        answer.pipe(res);
      },
    );
    upstream.on('error', () => res.destroy());
    res.on('close', () => upstream.destroy());
    req.pipe(upstream);
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    route: (to) => { route.to = to; },
    stop: () => new Promise((resolve) => { server.closeAllConnections(); server.close(resolve); }),
  };
}

// startFixtureRelay serves flags.yaml, to the key API_KEY, and returns the relay.
async function startFixtureRelay() {
  const store = new LiveStore({ fixture: loadFlagsYAML() });
  store.publish([{ name: 'integration', document: 'fixture', keys: [API_KEY] }]);
  const relay = await startRelay(store, { poll: '1h' });
  return {
    url: relay.url,
    stop: async () => {
      await relay.stop();
      store.close();
    },
  };
}

// expectedDetails maps the wire answer of a scenario to what the OpenFeature SDK surfaces for a typed evaluation:
// an error answer gives the default value, reason ERROR and the error code; an answer with no value (a disabled
// flag) gives the default value with the reason of the answer; otherwise the answer itself.
function expectedDetails(scenario, defaultValue) {
  const { body } = scenario;
  if (body.errorCode) {
    return { value: defaultValue, variant: undefined, reason: 'ERROR', errorCode: body.errorCode };
  }
  if (!('value' in body)) {
    return { value: defaultValue, variant: body.variant, reason: body.reason };
  }
  return { value: body.value, variant: body.variant, reason: body.reason };
}

const TYPE_SUFFIXES = ['boolean', 'string', 'integer', 'float', 'object', 'array'];

// scenarioType is the type the scenario is evaluated as: the type of its value, or the type named by its flag key.
function scenarioType(scenario) {
  const { value } = scenario.body;
  if (typeof value === 'boolean' || typeof value === 'string') {
    return typeof value;
  }
  if (typeof value === 'number') {
    return 'number';
  }
  if (value !== undefined) {
    return 'object';
  }
  const suffix = scenario.flag.split('_').pop();
  if (suffix === 'string') {
    return 'string';
  }
  return TYPE_SUFFIXES.includes(suffix) && suffix !== 'boolean' ? 'object' : 'boolean';
}

// defaultFor is a default value that differs from what the scenario expects, so a value that came from the
// default instead of from the relay fails the assertion.
function defaultFor(type, scenario) {
  switch (type) {
    case 'boolean':
      return scenario.body.value === true ? false : scenario.body.value === false ? true : false;
    case 'string':
      return 'the-default';
    case 'number':
      return -1;
    default:
      return { default: true };
  }
}

module.exports = {
  API_KEY,
  LiveStore,
  defaultFor,
  expectedDetails,
  loadFlagsYAML,
  loadScenarios,
  loadSequences,
  scenarioType,
  sleep,
  STREAM_PATH,
  startBalancer,
  startFixtureRelay,
  startRelay,
  waitUntil,
};
