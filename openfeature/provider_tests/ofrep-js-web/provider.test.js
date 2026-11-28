'use strict';

// The official OFREP web provider (@openfeature/ofrep-web-provider) with the OpenFeature web SDK, run in Node
// against a real relay. It evaluates in bulk, sends If-None-Match, polls and follows the flag change stream, so
// the suite runs the scenarios of ../ofrep-scenarios/scenarios.json (one evaluation context per scenario) and the
// sequences of sequences.json that one provider can express (see ../ofrep-scenarios/README.md).

const { afterAll, beforeAll, describe, expect, test } = require('@jest/globals');
const { OFREPWebProvider } = require('@openfeature/ofrep-web-provider');
const { OpenFeature, ProviderEvents } = require('@openfeature/web-sdk');

const {
  API_KEY, LiveStore, defaultFor, expectedDetails, loadScenarios, loadSequences, scenarioType, startFixtureRelay,
  startRelay, waitUntil,
} = require('../ofrep-scenarios/js/harness');

const POLL_INTERVAL_MS = 200;
const DETAILS = {
  boolean: 'getBooleanDetails', string: 'getStringDetails', number: 'getNumberDetails', object: 'getObjectDetails',
};
const FALLBACK = 'the-default';

// recordingFetch wraps fetch to log every request of the provider: the conditional header it sent and what it got.
function recordingFetch(log) {
  return async (input, init) => {
    const request = new Request(input, init);
    const response = await fetch(request);
    log.push({
      url: new URL(request.url),
      ifNoneMatch: request.headers.get('if-none-match'),
      status: response.status,
      etag: response.headers.get('etag'),
    });
    return response;
  };
}

// Probe is one provider bound to its own domain: its relay, flag set key and evaluation context.
class Probe {
  constructor(domain, baseUrl, key, context) {
    this.domain = domain;
    this.context = context;
    this.log = [];
    this.events = [];
    this.expectedEvents = 0;
    this.publishMark = 0;
    this.provider = new OFREPWebProvider({
      baseUrl,
      headers: key ? [['X-API-Key', key]] : [],
      pollInterval: POLL_INTERVAL_MS,
      cacheMode: 'disabled',
      fetchImplementation: recordingFetch(this.log),
    });
  }

  async start() {
    await OpenFeature.setContext(this.domain, this.context);
    await OpenFeature.setProviderAndWait(this.domain, this.provider);
    this.client = OpenFeature.getClient(this.domain);
    this.client.addHandler(ProviderEvents.ConfigurationChanged, (details) => this.events.push(details));
  }

  details(flag, want) {
    const type = want === undefined ? 'string' : typeof want === 'object' ? 'object' : typeof want;
    const fallback = type === 'boolean' ? want !== true : type === 'number' ? -1 : type === 'object' ? { default: true } : FALLBACK;
    return this.client[DETAILS[type]](flag, fallback);
  }
}

// check asserts what a sequence step expects of the flags a probe serves; it throws until it holds.
function check(probe, flags, expectation) {
  const want = expectation.values || {};
  for (const [flag, value] of Object.entries(want)) {
    const got = probe.details(flag, value);
    expect({ flag, value: got.value, errorCode: got.errorCode }).toEqual({ flag, value, errorCode: undefined });
  }
  for (const [flag, reason] of Object.entries(expectation.reasons || {})) {
    expect({ flag, reason: probe.details(flag).reason }).toEqual({ flag, reason });
  }
  for (const flag of expectation.noValue || []) {
    expect({ flag, value: probe.details(flag).value }).toEqual({ flag, value: FALLBACK });
  }
  for (const flag of expectation.absent || []) {
    expect({ flag, errorCode: probe.details(flag).errorCode }).toEqual({ flag, errorCode: 'FLAG_NOT_FOUND' });
  }
  for (const [flag, metadata] of Object.entries(expectation.flagMetadata || {})) {
    expect(probe.details(flag).flagMetadata).toMatchObject(metadata);
  }
  if (expectation.metadata === 'absent') {
    expect(probe.details('no-such-flag-key').flagMetadata).toEqual({});
  }
  if (expectation.errorCode) {
    for (const flag of flags) {
      expect({ flag, errorCode: probe.details(flag).errorCode }).toEqual({ flag, errorCode: expectation.errorCode });
    }
  }
}

describe('scenarios, one evaluation context each', () => {
  let relay;
  let client;
  const scenarios = loadScenarios();

  beforeAll(async () => {
    relay = await startFixtureRelay();
    const provider = new OFREPWebProvider({
      baseUrl: relay.url, headers: [['X-API-Key', API_KEY]], cacheMode: 'disabled',
    });
    await OpenFeature.setProviderAndWait(provider, { targetingKey: 'first' });
    client = OpenFeature.getClient();
  });

  afterAll(async () => {
    await OpenFeature.close();
    await relay.stop();
  });

  test.each(scenarios.map((scenario) => [scenario.name, scenario]))('bulk: %s', async (_name, scenario) => {
    await OpenFeature.setContext(scenario.context);
    const type = scenarioType(scenario);
    const fallback = defaultFor(type, scenario);
    const got = client[DETAILS[type]](scenario.flag, fallback);
    const want = scenario.bulk === 'omitted'
      ? { value: fallback, variant: undefined, reason: 'ERROR', errorCode: 'FLAG_NOT_FOUND' }
      : expectedDetails(scenario, fallback, true);

    expect(got.flagKey).toBe(scenario.flag);
    expect(got.value).toEqual(want.value);
    expect(got.variant).toBe(want.variant);
    expect(got.reason).toBe(want.reason);
    expect(got.errorCode).toBe(want.errorCode);
    for (const [key, value] of Object.entries(scenario.metadata || {})) {
      expect(got.flagMetadata[key]).toEqual(value);
    }
    for (const key of scenario.absentMetadata || []) {
      expect(got.flagMetadata).not.toHaveProperty(key);
    }
  });
});

// A sequence is run by one provider per (relay, flag set key, context), against the relay it names. A sequence
// that needs two relays (one held behind, one notifying) cannot be given to a provider that talks to one.
const sequenceFile = loadSequences();
const relaysOf = (seq) => new Set(seq.steps.filter((step) => step.relay).map((step) => step.relay));
const runnable = sequenceFile.sequences.filter((seq) => relaysOf(seq).size === 1);
const notRun = sequenceFile.sequences.filter((seq) => relaysOf(seq).size > 1);

describe('sequences', () => {
  test('the sequences that are not run need two relays', () => {
    expect(notRun.map((seq) => [...relaysOf(seq)].sort())).toEqual(notRun.map(() => ['a', 'b']));
    expect(notRun).toHaveLength(3);
  });

  test.each(runnable.map((seq) => [seq.name, seq]))('%s', async (_name, seq) => {
    const store = new LiveStore(sequenceFile.documents);
    store.publish(seq.store);
    const relays = {};
    const probes = new Map();
    const stopRelays = [];
    for (const [name, opts] of Object.entries(seq.relays || { a: {} })) {
      const relay = await startRelay(store, opts);
      relays[name] = relay.url;
      stopRelays.push(relay.stop);
    }
    let published = false;
    try {
      for (const step of seq.steps) {
        if (step.do === 'publish') {
          store.publish(step.store);
          published = true;
          for (const probe of probes.values()) {
            probe.publishMark = probe.log.length;
          }
        } else if (step.do === 'request') {
          await requestStep(step, published);
        } else if (step.do === 'event') {
          await eventStep(step);
        }
        // connect: the provider opens the stream the bulk response advertises; the event step observes it
      }
      for (const probe of probes.values()) {
        await settle(probe, Boolean(Object.values(seq.relays || {}).some((opts) => opts.stream)));
      }
    } finally {
      await OpenFeature.clearProviders();
      for (const stop of stopRelays) {
        await stop();
      }
      store.close();
    }

    async function probeFor(step) {
      const id = `${seq.name}|${step.relay}|${step.key}|${step.context}`;
      if (probes.has(id)) {
        return probes.get(id);
      }
      const probe = new Probe(id, relays[step.relay], step.key, sequenceFile.contexts[step.context]);
      if (step.expect.status === 401 || step.expect.status === 403) {
        // the provider reports a key the relay refuses as a fatal error of its initialization
        const cause = step.expect.status === 401 ? 'OFREPApiUnauthorizedError' : 'OFREPForbiddenError';
        await expect(probe.start()).rejects.toMatchObject({ code: 'PROVIDER_FATAL', cause: { name: cause } });
        return null;
      }
      await probe.start();
      probes.set(id, probe);
      return probe;
    }

    async function requestStep(step, afterPublish) {
      const existed = probes.has(`${seq.name}|${step.relay}|${step.key}|${step.context}`);
      const probe = await probeFor(step);
      if (probe === null) {
        return;
      }
      const flags = step.single ? [step.single] : [];
      let changed = false;
      try {
        check(probe, flags, step.expect);
      } catch {
        changed = true;
      }
      await waitUntil(() => check(probe, flags, step.expect));
      // a probe that held the old answer when the step started gets a ConfigurationChanged event, and a probe that
      // is new holds the old answer only when the change had not been applied yet
      if (step.eventually && (changed || (existed && afterPublish))) {
        probe.expectedEvents += 1;
        const names = [
          ...Object.keys(step.expect.reasons || {}), ...(step.expect.absent || []), ...(step.expect.noValue || []),
        ];
        await waitUntil(() => expect(probe.events.length).toBeGreaterThanOrEqual(probe.expectedEvents));
        const { flagsChanged } = probe.events[probe.expectedEvents - 1];
        expect(flagsChanged.length).toBeGreaterThan(0);
        for (const name of names) {
          expect(flagsChanged).toContain(name);
        }
      }
      if (step.expect.status === 304) {
        await waitUntil(() => {
          const answered = probe.log.slice(probe.publishMark).filter((entry) => entry.ifNoneMatch !== null);
          expect(answered.map((entry) => [entry.status, entry.etag === entry.ifNoneMatch]))
            .toContainEqual([304, true]);
        });
      }
    }

    // The provider follows the stream: after a publish it refetches with the identity of the new configuration
    // that the event carried, and it keeps sending the tag of what it holds.
    async function eventStep() {
      const probe = [...probes.values()][0];
      probe.expectedEvents += 1;
      await waitUntil(() => {
        const refetch = probe.log.slice(probe.publishMark).find((entry) => entry.url.searchParams.has('flagConfigEtag'));
        expect(refetch).toBeDefined();
        expect(refetch.url.searchParams.get('flagConfigEtag')).not.toBe('');
        expect(Number(refetch.url.searchParams.get('flagConfigLastModified'))).toBeGreaterThan(0);
        expect(refetch.ifNoneMatch).not.toBeNull();
        expect(refetch.status).toBe(200);
        expect(refetch.etag).not.toBe(refetch.ifNoneMatch);
        expect(probe.events.length).toBeGreaterThanOrEqual(probe.expectedEvents);
      });
    }
  });
});

describe('context change', () => {
  let store;
  let relay;
  let probe;

  beforeAll(async () => {
    store = new LiveStore(sequenceFile.documents);
    store.publish([{ name: 'set-a', document: 'v1', keys: ['key-a'] }]);
    relay = await startRelay(store, { poll: '1h' });
    probe = new Probe('context-change', relay.url, 'key-a', { targetingKey: 'u1', plan: 'free' });
    await probe.start();
  });

  afterAll(async () => {
    await OpenFeature.clearProviders();
    await relay.stop();
    store.close();
  });

  test('the same targeting key keeps its tag and the relay answers the new context in full', async () => {
    expect(probe.details('plan', 'x').value).toBe('free-text');
    const before = probe.log.length;
    await OpenFeature.setContext(probe.domain, { targetingKey: 'u1', plan: 'pro' });
    const request = probe.log[before];
    expect(request.ifNoneMatch).toBe(probe.log[before - 1].etag);
    expect(request.status).toBe(200);
    expect(request.etag).not.toBe(request.ifNoneMatch);
    expect(probe.details('plan', 'x').value).toBe('pro-text');
  });

  test('another targeting key starts without a tag', async () => {
    const before = probe.log.length;
    await OpenFeature.setContext(probe.domain, { targetingKey: 'u2', plan: 'free' });
    expect(probe.log[before].ifNoneMatch).toBeNull();
    expect(probe.log[before].status).toBe(200);
    expect(probe.details('plan', 'x').value).toBe('free-text');
  });
});

// settle waits for two more polls of the provider and checks it saw exactly the changes the sequence expected, and
// that it always sent the tag of the last full answer and was answered 304 or a different tag.
async function settle(probe, streamed) {
  const mark = probe.log.length;
  if (!streamed) {
    await waitUntil(() => expect(probe.log.length).toBeGreaterThanOrEqual(mark + 2));
  }
  expect(probe.events).toHaveLength(probe.expectedEvents);
  let held = null;
  for (const entry of probe.log) {
    expect(entry.ifNoneMatch).toBe(held);
    if (entry.status === 304) {
      expect(entry.etag).toBe(held);
    } else {
      expect(entry.status).toBe(200);
      if (held !== null) {
        expect(entry.etag).not.toBe(held);
      }
      held = entry.etag;
    }
  }
}
