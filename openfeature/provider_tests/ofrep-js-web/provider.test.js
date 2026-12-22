'use strict';

// The official OFREP web provider (@openfeature/ofrep-web-provider) with the OpenFeature web SDK, run in Node
// against a real relay. It evaluates in bulk, sends If-None-Match, polls and follows the flag change stream, so
// the suite runs every scenario of ../ofrep-scenarios/scenarios.json (one evaluation context per scenario) and every
// sequence of sequences.json (see ../ofrep-scenarios/README.md for how a step is run through a provider, and for the
// steps a provider cannot send).

const { afterAll, beforeAll, describe, expect, test } = require('@jest/globals');
const { OFREPWebProvider } = require('@openfeature/ofrep-web-provider');
const { OpenFeature, ProviderEvents } = require('@openfeature/web-sdk');

const {
  API_KEY, LiveStore, checkedScenarios, checkedSequences, defaultFor, expectedDetails, scenarioType,
  startBalancer, startFixtureRelay, startRelay, STREAM_PATH, waitUntil,
} = require('../ofrep-scenarios/js/harness');

const POLL_INTERVAL_MS = 200;
const NEVER_POLL_MS = 3600000;
const DETAILS = {
  boolean: 'getBooleanDetails', string: 'getStringDetails', number: 'getNumberDetails', object: 'getObjectDetails',
};
const FALLBACK = 'the-default';

// The steps of sequences.json that a provider cannot send, by sequence name and step index. A step that is neither
// run nor in this list fails the suite, and so does an entry that names no step. The README lists the same.
const FOREIGN_TAG = 'the provider sends If-None-Match with the tag of its own last answer only, and this step sends '
  + 'a tag it does not hold (another context or flag set, or an answer it has replaced)';
const CRAFTED_QUERY = 'the provider sends flagConfigEtag and flagConfigLastModified as the stream event gave them, '
  + 'and this step sends other values';
const NO_REQUEST = 'a provider that follows the stream sends no request between two events, and this step is a '
  + 'conditional request without the stream query';
const NOT_EXPRESSIBLE = [
  ['bulk ETag: a flag value changed and published', 4, FOREIGN_TAG],
  ['bulk ETag: a tag of one context never validates another context whose result differs', 1, FOREIGN_TAG],
  ['bulk ETag: a tag of one context never validates another context whose result differs', 3, FOREIGN_TAG],
  ['flag sets are isolated, single and bulk', 3, FOREIGN_TAG],
  ['flag sets are isolated, single and bulk', 4, FOREIGN_TAG],
  ['flag sets are isolated, single and bulk', 5, FOREIGN_TAG],
  ['flag sets are isolated, single and bulk', 6, FOREIGN_TAG],
  ['a replica that is behind answers a change-triggered refetch from the new configuration', 4, NO_REQUEST],
  ['a replica that is behind answers a change-triggered refetch from the new configuration', 6, NO_REQUEST],
  ['a replica that is behind, notified with the date only', 4, CRAFTED_QUERY],
  ['a made up configuration identity is answered with what the relay has', 1, CRAFTED_QUERY],
  ['a made up configuration identity is answered with what the relay has', 2, CRAFTED_QUERY],
  ['a made up configuration identity is answered with what the relay has', 3, CRAFTED_QUERY],
];

// recordingFetch wraps fetch to log every request of the provider: what it sent and what it got.
function recordingFetch(log) {
  return async (input, init) => {
    const request = new Request(input, init);
    const sent = JSON.parse(await request.clone().text());
    const response = await fetch(request);
    const text = await response.clone().text();
    log.push({
      url: new URL(request.url),
      context: sent.context,
      ifNoneMatch: request.headers.get('if-none-match'),
      status: response.status,
      etag: response.headers.get('etag'),
      bodyLength: text.length,
      body: response.status === 200 ? JSON.parse(text) : null,
    });
    return response;
  };
}

// Probe is one provider bound to its own domain: its relay, flag set key and evaluation context.
class Probe {
  constructor(domain, baseUrl, key, context, pollIntervalMs = POLL_INTERVAL_MS) {
    this.domain = domain;
    this.key = key;
    this.context = context;
    this.log = [];
    this.events = [];
    this.publishMark = 0;
    this.provider = new OFREPWebProvider({
      baseUrl,
      headers: key ? [['X-API-Key', key]] : [],
      pollInterval: pollIntervalMs,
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

  // answers are the full answers (200) of the log; held is the tag of the last answer, a 304 included
  get answers() {
    return this.log.filter((entry) => entry.status === 200);
  }

  get held() {
    const last = this.log.filter((entry) => entry.status === 200 || entry.status === 304).pop();
    return last ? last.etag : null;
  }

  // changes are the flag names that each full answer changed, as the relay answered them: what the provider must
  // have told with a ConfigurationChanged event, one event per answer that changed something.
  get changes() {
    const out = [];
    let previous = null;
    for (const { body } of this.answers) {
      const current = Object.fromEntries(body.flags.map((flag) => [flag.key, JSON.stringify(flag)]));
      if (previous !== null) {
        const names = new Set([...Object.keys(previous), ...Object.keys(current)]);
        const changed = [...names].filter((name) => previous[name] !== current[name]).sort();
        if (changed.length > 0) {
          out.push(changed);
        }
      }
      previous = current;
    }
    return out;
  }

  // assertEvents holds when the provider told exactly the changes of the answers, in order.
  assertEvents() {
    expect(this.events.map((event) => [...event.flagsChanged].sort())).toEqual(this.changes);
  }
}

describe('scenarios, one evaluation context each', () => {
  let relay;
  let client;
  const scenarios = checkedScenarios();
  let ran = 0;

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
    // every scenario of the file ran
    expect(ran).toBe(scenarios.length);
  });

  test.each(scenarios.map((scenario) => [scenario.name, scenario]))('bulk: %s', async (_name, scenario) => {
    ran += 1;
    await OpenFeature.setContext(scenario.context);
    const type = scenarioType(scenario);
    const fallback = defaultFor(type, scenario);
    const got = client[DETAILS[type]](scenario.flag, fallback);
    const want = scenario.bulk === 'omitted'
      ? { value: fallback, variant: undefined, reason: 'ERROR', errorCode: 'FLAG_NOT_FOUND' }
      : expectedDetails(scenario, fallback);

    expect(got.flagKey).toBe(scenario.flag);
    expect(got.value).toEqual(want.value);
    expect(got.variant).toBe(want.variant);
    expect(got.reason).toBe(want.reason);
    expect(got.errorCode).toBe(want.errorCode);
    for (const [key, value] of Object.entries(scenario.metadata || {})) {
      expect(got.flagMetadata[key]).toEqual(value);
    }
    // as in the conformance suite, a scenario without metadata does not check it
    for (const key of scenario.metadata ? scenario.absentMetadata || [] : []) {
      expect(got.flagMetadata).not.toHaveProperty(key);
    }
  });
});


const sequenceFile = checkedSequences();
const isListed = (name, idx) => NOT_EXPRESSIBLE.some(([listed, step]) => listed === name && step === idx);

// resolve gives the value of $name (the tag a step saved) or $name.field (a field of a saved stream event).
function resolve(vars, text) {
  const [name, field] = text.slice(1).split('.');
  const value = field ? vars[name][field] : vars[name];
  expect(value).toBeDefined();
  return value;
}

function assertFlagChecks(probe, items, want, count) {
  for (const [flag, value] of Object.entries(want.values || {})) {
    count(() => {
      const got = probe.details(flag, value);
      expect({ value: got.value, errorCode: got.errorCode }).toEqual({ value, errorCode: undefined });
      expect(items[flag].value).toEqual(value);
    });
  }
  for (const [flag, reason] of Object.entries(want.reasons || {})) {
    count(() => {
      expect(probe.details(flag).reason).toBe(reason);
      expect(items[flag].reason).toBe(reason);
    });
  }
  for (const flag of want.noValue || []) {
    count(() => {
      expect(probe.details(flag).value).toBe(FALLBACK);
      expect(items[flag]).not.toHaveProperty('value');
    });
  }
  for (const flag of want.absent || []) {
    count(() => {
      expect(probe.details(flag).errorCode).toBe('FLAG_NOT_FOUND');
      expect(items).not.toHaveProperty(flag);
    });
  }
}

function assertMetadataChecks(probe, answer, items, want, count) {
  for (const [flag, metadata] of Object.entries(want.flagMetadata || {})) {
    count(() => {
      expect(probe.details(flag).flagMetadata).toMatchObject(metadata);
      expect(items[flag].metadata).toMatchObject(metadata);
    });
  }
  if (want.metadata === 'absent') {
    count(() => {
      expect(answer.body).not.toHaveProperty('metadata');
      expect(probe.details('no-such-flag-key').flagMetadata).toEqual({});
    });
  }
}

function assertEtagCheck(probe, wantEtag, vars, count) {
  if (!wantEtag) {
    return;
  }
  if (wantEtag === 'present') {
    count(() => expect(probe.held).toMatch(/^"/));
    return;
  }
  const [relation, name] = wantEtag.split(':');
  count(() => (relation === 'same' ? expect(probe.held).toBe(vars[name]) : expect(probe.held).not.toBe(vars[name])));
}

function assertResponseExtras(probe, answer, items, want, names, vars, count) {
  if (want.errorCode) {
    // a single evaluation that answers 404 is, in the bulk answer, an item the answer does not have
    for (const flag of names) {
      count(() => {
        expect(probe.details(flag).errorCode).toBe(want.errorCode);
        expect(items).not.toHaveProperty(flag);
      });
    }
  }
  if (want.eventStreams === 'url') {
    count(() => {
      expect(answer.body.eventStreams).toHaveLength(1);
      expect(answer.body.eventStreams[0]).toMatchObject({ type: 'sse', url: expect.any(String) });
      expect(answer.body.eventStreams[0]).not.toHaveProperty('endpoint');
    });
  }
  assertEtagCheck(probe, want.etag, vars, count);
}

// assertState asserts what a request step expects of the provider bound to the step and of the full answer it holds,
// as a number of assertions made; it throws until the provider holds it.
function assertState(probe, step, vars) {
  const want = step.expect;
  const names = step.single ? [step.single] : [];
  const answer = probe.answers.at(-1);
  const items = Object.fromEntries(answer.body.flags.map((flag) => [flag.key, flag]));
  let made = 0;
  const count = (fn) => {
    fn();
    made += 1;
  };

  if (want.status === 200) {
    count(() => expect(answer.status).toBe(200));
  }
  assertFlagChecks(probe, items, want, count);
  assertMetadataChecks(probe, answer, items, want, count);
  assertResponseExtras(probe, answer, items, want, names, vars, count);
  if (made === 0) {
    throw Object.assign(new Error(`nothing is asserted for ${JSON.stringify(step)}`), { fatal: true });
  }
}

// assertConditional asserts the conditional request of the provider that a step with If-None-Match (and the stream
// query) stands for: it sent the tag, with the query values the step names, and was answered as the step says.
function assertConditional(probe, step, vars, from) {
  const tag = resolve(vars, step.ifNoneMatch);
  const sent = probe.log.slice(from).filter((entry) => entry.ifNoneMatch === tag
    && Object.entries(step.query || {}).every(([key, value]) => entry.url.searchParams.get(key) === resolve(vars, value)));
  const answered = sent.filter((entry) => entry.status === step.expect.status);
  expect(answered.length).toBeGreaterThan(0);
  const [entry] = answered;
  if (step.expect.status === 304) {
    expect(entry.etag).toBe(tag);
    expect(entry.bodyLength).toBe(step.expect.emptyBody ? 0 : entry.bodyLength);
  } else {
    expect(entry.etag).not.toBe(tag);
  }
}

describe('sequences', () => {
  let ran = 0;
  const used = new Set();

  afterAll(() => {
    // every sequence of the file ran, and every step that is not expressible is a step of a sequence
    expect(ran).toBe(sequenceFile.sequences.length);
    expect([...used].sort()).toEqual(NOT_EXPRESSIBLE.map(([name, idx]) => `${name}|${idx}`).sort());
  });

  async function setupSequenceRelays(store, specs, streamed, cleanups) {
    const relays = {};
    let balancer;
    if (streamed) {
      balancer = await startBalancer();
      cleanups.push(balancer.stop);
    }
    for (const [name, opts] of specs) {
      const relay = await startRelay(store, streamed ? { ...opts, streamBaseUrl: balancer.url } : opts);
      cleanups.push(relay.stop);
      relays[name] = relay.url;
    }
    if (streamed) {
      const notifier = specs.find(([, opts]) => opts.stream)[0];
      const replica = (specs.find(([, opts]) => !opts.stream) || [notifier])[0];
      const [notifierUrl, replicaUrl] = [relays[notifier], relays[replica]];
      balancer.route((path) => (path === STREAM_PATH ? notifierUrl : replicaUrl));
      relays[replica] = balancer.url;
    }
    return { relays, balancer };
  }

  async function cleanupSequence(cleanups) {
    const failures = [];
    await OpenFeature.clearProviders().catch((err) => failures.push(err));
    for (const cleanup of cleanups.reverse()) {
      await Promise.resolve().then(cleanup).catch((err) => failures.push(err));
    }
    return failures.length > 0 ? failures[0] : null;
  }

  test.each(sequenceFile.sequences.map((seq) => [seq.name, seq]))('%s', async (_name, seq) => {
    ran += 1;
    const cleanups = [];
    const probes = new Map();
    const vars = {};
    const specs = Object.entries(seq.relays || { a: {} });
    // a relay that notifies and a replica that is held behind are the deployment behind a load balancer: the balancer
    // sends the change stream to the relay that notifies and everything else to the replica, and the provider talks to
    // the balancer only. A relay that notifies alone is behind the balancer too, so what the stream said is recorded.
    const streamed = specs.some(([, opts]) => opts.stream);
    let relays = {};
    let balancer;
    let published = false;
    let publishedMs = 0;
    let consumed = 0;
    let streamKey = null;
    let primary = null;
    let cleanupError = null;

    try {
      const store = new LiveStore(sequenceFile.documents);
      cleanups.push(() => store.close());
      store.publish(seq.store);
      ({ relays, balancer } = await setupSequenceRelays(store, specs, streamed, cleanups));
      await runSteps(store);
      for (const probe of probes.values()) {
        await settle(probe, streamed);
      }
    } catch (err) {
      primary = err;
      throw err;
    } finally {
      cleanupError = await cleanupSequence(cleanups);
    }

    if (primary === null && cleanupError !== null) {
      throw cleanupError;
    }

    async function runSteps(store) {
      for (const [idx, step] of seq.steps.entries()) {
        if (step.do === 'request' && isListed(seq.name, idx)) {
          used.add(`${seq.name}|${idx}`);
        } else if (step.do === 'publish') {
          store.publish(step.store);
          published = true;
          publishedMs = store.createdAtMs();
          for (const probe of probes.values()) {
            probe.publishMark = probe.log.length;
          }
        } else if (step.do === 'request') {
          await requestStep(step);
        } else if (step.do === 'connect') {
          streamKey = step.key;
          await waitUntil(() => expect(balancer.streamRequests.map((url) => url.searchParams.get('apiKey') || ''))
            .toContain(step.key));
        } else {
          await eventStep(step);
        }
      }
    }

    async function probeFor(step) {
      const id = `${step.relay}|${step.key}|${step.context}`;
      if (probes.has(id)) {
        return probes.get(id);
      }
      const probe = new Probe(`${seq.name}|${id}`, relays[step.relay], step.key, sequenceFile.contexts[step.context]);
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

    async function requestStep(step) {
      const existed = probes.has(`${step.relay}|${step.key}|${step.context}`);
      const probe = await probeFor(step);
      if (probe === null) {
        return;
      }
      const from = probe.log.length;
      let changed = false;
      try {
        assertState(probe, step, vars);
      } catch {
        changed = true;
      }
      await waitUntil(() => assertState(probe, step, vars));
      if (step.ifNoneMatch) {
        // a 304 is the answer to a poll, which the step waits for; a 200 is the refetch after the last publish
        await waitUntil(() => assertConditional(probe, step, vars, step.expect.status === 304 && !streamed ? from : probe.publishMark));
      }
      if (step.save) {
        vars[step.save] = probe.held;
      }
      // a probe that held the old answer when the step started is told the change, and so is a probe that is new
      // when it held the old answer because the change had not been applied yet
      if (step.eventually && (changed || (existed && published))) {
        await waitUntil(() => expect(probe.events.length).toBe(probe.changes.length));
        const names = [
          ...Object.keys(step.expect.reasons || {}), ...(step.expect.absent || []), ...(step.expect.noValue || []),
          ...Object.keys(step.expect.values || {}),
        ];
        expect(probe.events.at(-1).flagsChanged).toEqual(expect.arrayContaining(names.filter((name) => (
          probe.changes.at(-1).includes(name)))));
        expect(names.some((name) => probe.changes.at(-1).includes(name))).toBe(true);
      }
    }

    // The provider follows the stream: the event the relay sent names the new configuration, and the provider
    // refetches with exactly those two values and the tag it holds, is answered in full with a new tag, and tells it.
    async function eventStep(step) {
      const probe = [...probes.values()].find((candidate) => candidate.key === streamKey);
      let index = consumed;
      const event = await waitUntil(() => {
        const found = balancer.events.findIndex((candidate, at) => at >= consumed
          && candidate.type === 'refetchEvaluation' && Number(candidate.lastModified) * 1000 >= publishedMs);
        expect(found).toBeGreaterThanOrEqual(0);
        index = found;
        return balancer.events[found];
      });
      consumed = index + 1;
      vars[step.save] = { etag: event.etag, lastModified: String(event.lastModified) };
      await waitUntil(() => {
        const refetch = probe.log.slice(probe.publishMark).find((entry) => (
          entry.url.searchParams.get('flagConfigEtag') === event.etag
          && entry.url.searchParams.get('flagConfigLastModified') === String(event.lastModified)));
        expect(refetch).toBeDefined();
        expect(refetch.ifNoneMatch).not.toBeNull();
        expect(refetch.status).toBe(200);
        expect(refetch.etag).not.toBe(refetch.ifNoneMatch);
        expect(probe.events).toHaveLength(probe.changes.length);
      });
      probe.assertEvents();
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
    probe = new Probe('context-change', relay.url, 'key-a', { targetingKey: 'u1', plan: 'free' }, NEVER_POLL_MS);
    await probe.start();
  });

  afterAll(async () => {
    await OpenFeature.clearProviders();
    await relay.stop();
    store.close();
  });

  // the request of a context change is the one that carries the new context
  const requestOf = (plan, from) => probe.log.slice(from).find((entry) => entry.context.plan === plan);

  test('the same targeting key keeps its tag and the relay answers the new context in full', async () => {
    expect(probe.details('plan', 'x').value).toBe('free-text');
    const before = probe.log.length;
    const tag = probe.held;
    await OpenFeature.setContext(probe.domain, { targetingKey: 'u1', plan: 'pro' });
    const request = requestOf('pro', before);
    expect(request.ifNoneMatch).toBe(tag);
    expect(request.status).toBe(200);
    expect(request.etag).not.toBe(tag);
    expect(probe.details('plan', 'x').value).toBe('pro-text');
  });

  test('another targeting key starts without a tag', async () => {
    const before = probe.log.length;
    await OpenFeature.setContext(probe.domain, { targetingKey: 'u2', plan: 'other' });
    const request = requestOf('other', before);
    expect(request.context.targetingKey).toBe('u2');
    expect(request.ifNoneMatch).toBeNull();
    expect(request.status).toBe(200);
    expect(probe.details('plan', 'x').value).toBe('free-text');
  });
});

// settle waits for two more polls of a provider that polls, and checks that the provider told exactly the changes of
// the answers it got, and that it always sent the tag of the last answer and was answered 304 or a new tag.
async function settle(probe, streamed) {
  const mark = probe.log.length;
  if (!streamed) {
    await waitUntil(() => expect(probe.log.length).toBeGreaterThanOrEqual(mark + 2));
  }
  await waitUntil(() => probe.assertEvents());
  let held = null;
  for (const entry of probe.log) {
    expect(entry.ifNoneMatch).toBe(held);
    if (entry.status === 304) {
      expect(entry.etag).toBe(held);
      expect(entry.bodyLength).toBe(0);
    } else {
      expect(entry.status).toBe(200);
      if (held !== null) {
        expect(entry.etag).not.toBe(held);
      }
      held = entry.etag;
    }
  }
}
