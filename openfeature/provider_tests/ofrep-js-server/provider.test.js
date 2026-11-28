'use strict';

// The official OFREP provider for Node.js (@openfeature/ofrep-provider) with the OpenFeature server SDK, against a
// real relay that serves ../ofrep-scenarios/flags.yaml. Every scenario of scenarios.json is evaluated through the
// OpenFeature client and the details the SDK surfaces are compared with what the scenario expects.

const { afterAll, beforeAll, describe, expect, test } = require('@jest/globals');
const { OFREPProvider } = require('@openfeature/ofrep-provider');
const { OpenFeature } = require('@openfeature/server-sdk');

const {
  API_KEY, defaultFor, expectedDetails, loadScenarios, scenarioType, startFixtureRelay,
} = require('../ofrep-scenarios/js/harness');

const scenarios = loadScenarios();
const DETAILS = {
  boolean: 'getBooleanDetails', string: 'getStringDetails', number: 'getNumberDetails', object: 'getObjectDetails',
};

describe('OFREP provider for Node.js', () => {
  let relay;
  let client;

  beforeAll(async () => {
    relay = await startFixtureRelay();
    await OpenFeature.setProviderAndWait(
      new OFREPProvider({ baseUrl: relay.url, headers: [['X-API-Key', API_KEY]] }),
    );
    client = OpenFeature.getClient();
  });

  afterAll(async () => {
    await OpenFeature.close();
    await relay.stop();
  });

  test.each(scenarios.map((scenario) => [scenario.name, scenario]))('single: %s', async (_name, scenario) => {
    const type = scenarioType(scenario);
    const fallback = defaultFor(type, scenario);
    const got = await client[DETAILS[type]](scenario.flag, fallback, scenario.context);
    const want = expectedDetails(scenario, fallback);

    expect(got.flagKey).toBe(scenario.flag);
    expect(got.value).toEqual(want.value);
    expect(got.variant).toBe(want.variant);
    expect(got.reason).toBe(want.reason);
    expect(got.errorCode).toBe(want.errorCode);
    if (want.errorCode) {
      expect(typeof got.errorMessage).toBe('string');
    } else {
      expect(got.errorMessage).toBeUndefined();
    }
    // The provider keeps the primitive entries of the flag metadata and drops objects, arrays and null.
    for (const [key, value] of Object.entries(scenario.metadata || {})) {
      expect(got.flagMetadata[key]).toEqual(value);
    }
    for (const key of scenario.absentMetadata || []) {
      expect(got.flagMetadata).not.toHaveProperty(key);
    }
  });
});
