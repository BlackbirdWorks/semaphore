// The GO Feature Flag web provider (@openfeature/go-feature-flag-web-provider) with the OpenFeature web SDK, against the
// extras relay (see ../extras/js/helper.js; its flag set is "js-web", API key "extras-js-web"). The provider evaluates
// the context once with the bulk endpoint of the relay (POST /v1/allflags), keeps the answer, and follows the changes
// of the flags through a WebSocket or a server sent events stream.
//
// The suite runs on the test runner of Node (node:test) and not on jest: jest runs the test in a context of its own,
// where the objects the provider parses are not the ones its comparison of two answers expects, and it reports flags
// that did not change.
const assert = require('node:assert/strict');
const { afterEach, describe, it } = require('node:test');
const { GoFeatureFlagWebProvider } = require('@openfeature/go-feature-flag-web-provider');
const { OpenFeature, ProviderEvents } = require('@openfeature/web-sdk');

const { extras, until } = require('../extras/js/helper');

const { relay: RELAY, key: KEY, publish, eventWith, streamsRegisteredReach } = extras('js-web');

const newProvider = (mode) => new GoFeatureFlagWebProvider({
  endpoint: RELAY, apiKey: KEY, mode, dataFlushInterval: 200,
});

describe('GO Feature Flag web provider for JavaScript, against the extras relay', { timeout: 120000 }, () => {
  afterEach(async () => {
    await OpenFeature.close();
  });

  it('evaluates every flag from the bulk answer of the relay', async () => {
    await publish('flags-v1.yaml', 'before');
    await OpenFeature.setContext({ targetingKey: 'web-user-1', tier: 'vip' });
    await OpenFeature.setProviderAndWait('web-bulk', newProvider('ws'));
    const client = OpenFeature.getClient('web-bulk');

    const bool = client.getBooleanDetails('extras_bool', false);
    assert.deepEqual([bool.value, bool.variant, bool.reason], [true, 'On', 'STATIC']);
    const str = client.getStringDetails('extras_string', 'default');
    assert.deepEqual([str.value, str.variant], ['before', 'before']);
    const int = client.getNumberDetails('extras_int', -1);
    assert.deepEqual([int.value, int.variant], [42, 'answer']);
    const float = client.getNumberDetails('extras_float', -1);
    assert.deepEqual([float.value, float.variant], [1.5, 'ratio']);
    const obj = client.getObjectDetails('extras_object', {});
    assert.deepEqual([obj.value, obj.variant], [{ name: 'semaphore', retries: 3 }, 'config']);
    const vip = client.getStringDetails('extras_targeted', 'default');
    assert.deepEqual([vip.value, vip.variant, vip.reason], ['vip-plan', 'vip', 'TARGETING_MATCH']);
    const missing = client.getStringDetails('extras_missing', 'default');
    assert.deepEqual([missing.value, missing.errorCode], ['default', 'FLAG_NOT_FOUND']);
  });

  for (const mode of ['ws', 'sse']) {
  it(`tells a published change over the ${mode} stream and evaluates the new value`, async () => {
    await publish('flags-v1.yaml', 'before');
    const changes = [];
    OpenFeature.addHandler(ProviderEvents.ConfigurationChanged, (event) => changes.push(event.flagsChanged));
    await OpenFeature.setContext({ targetingKey: `web-user-${mode}` });
    // the stream of the test before is closed, then the stream of this provider is registered on the relay: a change
    // that is published before that is not told to this client
    const transport = mode === 'ws' ? 'websocket' : 'sse';
    await streamsRegisteredReach(transport, 0);
    await OpenFeature.setProviderAndWait(`web-change-${mode}`, newProvider(mode));
    await streamsRegisteredReach(transport, 1);
    const client = OpenFeature.getClient(`web-change-${mode}`);

    assert.equal(client.getStringDetails('extras_string', 'default').value, 'before');
    const known = changes.length;

    await publish('flags-v2.yaml', 'after');
    await until('the provider to tell the change', async () => (changes.length > known ? true : undefined));

    assert.deepEqual(changes.slice(known), [['extras_string']]);
    const after = client.getStringDetails('extras_string', 'default');
    assert.deepEqual([after.value, after.variant], ['after', 'after']);
    assert.equal(client.getNumberDetails('extras_int', -1).value, 42);
  });
}

  it('sends a tracking event the exporter writes with the fields of the event', async () => {
    await publish('flags-v1.yaml', 'before');
    await OpenFeature.setContext({ targetingKey: 'web-user-3', email: 'web@example.com' });
    await OpenFeature.setProviderAndWait('web-tracking', newProvider('ws'));
    const client = OpenFeature.getClient('web-tracking');
    const key = `web-checkout-${Date.now()}`;

    client.track(key, { value: 99.77, currencyCode: 'USD', items: 3 });

    const got = await eventWith('tracking', (event) => event.key === key);
    assert.equal(typeof got.creationDate, 'number');
    delete got.creationDate;
    assert.deepEqual(got, {
      kind: 'tracking',
      contextKind: 'user',
      userKey: 'web-user-3',
      key,
      evaluationContext: { targetingKey: 'web-user-3', email: 'web@example.com' },
      trackingEventDetails: { value: 99.77, currencyCode: 'USD', items: 3 },
    });
  });
});
