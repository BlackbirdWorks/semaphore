// The tests of this file run against the extras relay (see ../extras/js/helper.js). The suite of this provider has its
// own flag set ("js", API key "extras-js").
const { afterEach, describe, expect, it } = require("@jest/globals");
const { OpenFeature } = require("@openfeature/server-sdk");
const {
  EvaluationType,
  GoFeatureFlagProvider,
} = require("@openfeature/go-feature-flag-provider");

const { extras } = require("../extras/js/helper");

const { relay: RELAY, key: KEY, publish, eventWith } = extras("js");

function newProvider(evaluationType) {
  return new GoFeatureFlagProvider({
    endpoint: RELAY,
    apiKey: KEY,
    evaluationType,
    flagChangePollingIntervalMs: 200,
    dataFlushInterval: 200,
  });
}

describe("GO Feature Flag provider for Node.js, against the extras relay", () => {
  afterEach(async () => {
    await OpenFeature.close();
  });

  it("sends a tracking event the exporter writes with the fields of the event", async () => {
    await publish("flags-v1.yaml", "before");
    await OpenFeature.setProviderAndWait("js-tracking", newProvider(EvaluationType.Remote));
    const client = OpenFeature.getClient("js-tracking");
    const key = `js-checkout-${Date.now()}`;
    const startedSeconds = Math.floor(Date.now() / 1000);

    client.track(
      key,
      { targetingKey: "js-user-1", email: "js@example.com", age: 31 },
      { value: 99.77, currencyCode: "USD", items: 3 },
    );

    const got = await eventWith("tracking", (event) => event.key === key);
    expect(got.creationDate).toBeGreaterThanOrEqual(startedSeconds);
    expect(got.creationDate).toBeLessThanOrEqual(Math.floor(Date.now() / 1000));
    delete got.creationDate;
    expect(got).toEqual({
      kind: "tracking",
      contextKind: "user",
      userKey: "js-user-1",
      key,
      evaluationContext: { targetingKey: "js-user-1", email: "js@example.com", age: 31 },
      trackingEventDetails: { value: 99.77, currencyCode: "USD", items: 3 },
    });
  });
});
