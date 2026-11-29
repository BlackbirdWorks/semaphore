// The tests of this file run against the extras relay (see ../extras/js/helper.js). The suite of this provider has its
// own flag set ("js", API key "extras-js").
const { afterEach, describe, expect, it } = require("@jest/globals");
const { OpenFeature, ServerProviderEvents } = require("@openfeature/server-sdk");
const {
  EvaluationType,
  GoFeatureFlagProvider,
} = require("@openfeature/go-feature-flag-provider");

const { extras, until } = require("../extras/js/helper");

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

  it("sends the evaluation event of an evaluation the exporter writes", async () => {
    await publish("flags-v1.yaml", "before");
    await OpenFeature.setProviderAndWait("js-feature", newProvider(EvaluationType.Remote));
    const client = OpenFeature.getClient("js-feature");
    const user = `js-user-${Date.now()}`;

    const details = await client.getStringDetails("extras_targeted", "default", { targetingKey: user, tier: "vip" });
    expect(details.value).toBe("vip-plan");

    const got = await eventWith("features", (event) => event.userKey === user);
    expect(got).toMatchObject({
      kind: "feature",
      contextKind: "user",
      key: "extras_targeted",
      variation: "vip",
      value: "vip-plan",
      default: false,
    });
  });

  it("evaluates every flag in process from the bulk configuration", async () => {
    await publish("flags-v1.yaml", "before");
    await OpenFeature.setProviderAndWait("js-bulk", newProvider(EvaluationType.InProcess));
    const client = OpenFeature.getClient("js-bulk");
    const ctx = { targetingKey: "js-user-3", tier: "std" };

    const bool = await client.getBooleanDetails("extras_bool", false, ctx);
    expect([bool.value, bool.variant, bool.reason]).toEqual([true, "On", "STATIC"]);
    const str = await client.getStringDetails("extras_string", "default", ctx);
    expect([str.value, str.variant]).toEqual(["before", "before"]);
    const int = await client.getNumberDetails("extras_int", -1, ctx);
    expect([int.value, int.variant]).toEqual([42, "answer"]);
    const float = await client.getNumberDetails("extras_float", -1, ctx);
    expect([float.value, float.variant]).toEqual([1.5, "ratio"]);
    const obj = await client.getObjectDetails("extras_object", {}, ctx);
    expect([obj.value, obj.variant]).toEqual([{ name: "semaphore", retries: 3 }, "config"]);
    const vip = await client.getStringDetails("extras_targeted", "default", { ...ctx, tier: "vip" });
    expect([vip.value, vip.reason]).toEqual(["vip-plan", "TARGETING_MATCH"]);
    const std = await client.getStringDetails("extras_targeted", "default", ctx);
    expect(std.value).toBe("standard-plan");
    const missing = await client.getStringDetails("extras_missing", "default", ctx);
    expect([missing.value, missing.errorCode]).toEqual(["default", "FLAG_NOT_FOUND"]);
  });

  it("tells a published change and evaluates the new value", async () => {
    await publish("flags-v1.yaml", "before");
    const changes = [];
    OpenFeature.addHandler(ServerProviderEvents.ConfigurationChanged, (event) => changes.push(event.flagsChanged));
    await OpenFeature.setProviderAndWait("js-change", newProvider(EvaluationType.InProcess));
    const client = OpenFeature.getClient("js-change");
    const ctx = { targetingKey: "js-user-4" };

    expect((await client.getStringDetails("extras_string", "default", ctx)).value).toBe("before");
    const known = changes.length;

    await publish("flags-v2.yaml", "after");
    await until("the provider to tell the change", async () => (changes.length > known ? true : undefined));

    expect(changes.slice(known)).toEqual([["extras_string"]]);
    const after = await client.getStringDetails("extras_string", "default", ctx);
    expect([after.value, after.variant]).toEqual(["after", "after"]);
    expect((await client.getNumberDetails("extras_int", -1, ctx)).value).toBe(42);
  });
});
