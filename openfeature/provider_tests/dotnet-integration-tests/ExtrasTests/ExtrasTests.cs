using System.Diagnostics;
using System.Text.Json.Nodes;
using OpenFeature;
using OpenFeature.Constant;
using OpenFeature.Model;
using OpenFeature.Providers.GOFeatureFlag;
using OpenFeature.Providers.GOFeatureFlag.Models;
using Value = OpenFeature.Model.Value;

namespace ExtrasTests;

/// <summary>
/// The tests of this class run against the extras relay (bootstrap-extras.yaml, started by integration_tests.sh): it
/// has exporters that write the batches they get to a directory, and a store the tests change with extras/publish.sh.
/// The suite of this provider has its own flag set ("dotnet", API key "extras-dotnet").
/// </summary>
[TestFixture]
[NonParallelizable]
public class ExtrasTests
{
    private const string Set = "dotnet";
    private const string Key = "extras-dotnet";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan PollEvery = TimeSpan.FromMilliseconds(50);

    // a missing variable fails the suite: the extras relay is started by integration_tests.sh
    private static readonly string Relay = Required("PROVIDER_EXTRAS_URL");
    private static readonly string Dir = Required("PROVIDER_EXTRAS_DIR");
    private static readonly string Extras = FindExtras();
    private static readonly HttpClient Http = new();

    private static string Required(string name) =>
        Environment.GetEnvironmentVariable(name) ?? throw new InvalidOperationException($"{name} is required (integration_tests.sh sets it)");

    private static string FindExtras()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null && !File.Exists(Path.Combine(dir.FullName, "extras", "publish.sh")))
        {
            dir = dir.Parent;
        }

        return Path.Combine(dir?.FullName ?? throw new InvalidOperationException("extras not found"), "extras");
    }

    [TearDown]
    public async Task Shutdown() => await Api.Instance.ShutdownAsync();

    /// <summary>Polls until the check returns a value, and fails after the bound.</summary>
    private static async Task<T> Until<T>(string what, Func<Task<T?>> check) where T : class
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            var got = await check();
            if (got != null)
            {
                return got;
            }

            if (clock.Elapsed > Wait)
            {
                throw new TimeoutException($"timed out waiting for {what}");
            }

            await Task.Delay(PollEvery);
        }
    }

    /// <summary>Writes a generation of the flag set of this suite and waits until the relay serves it.</summary>
    private static async Task Publish(string file, string wantString)
    {
        var info = new ProcessStartInfo(Path.Combine(Extras, "publish.sh"))
            { RedirectStandardOutput = true, RedirectStandardError = true };
        info.ArgumentList.Add(Path.Combine(Dir, "store"));
        info.ArgumentList.Add(Set);
        info.ArgumentList.Add(Path.Combine(Extras, file));
        using var process = Process.Start(info)!;
        var output = await process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        Assert.That(process.ExitCode, Is.EqualTo(0), output);

        await Until($"the relay to serve {file}", async () =>
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, $"{Relay}/ofrep/v1/evaluate/flags/extras_string")
            {
                Content = new StringContent("{\"context\":{\"targetingKey\":\"probe\"}}", System.Text.Encoding.UTF8, "application/json"),
            };
            request.Headers.Add("X-API-Key", Key);
            using var response = await Http.SendAsync(request);
            var body = JsonNode.Parse(await response.Content.ReadAsStringAsync());
            return body?["value"]?.GetValue<string>() == wantString ? "served" : null;
        });
    }

    /// <summary>The documents the exporter of that directory ("features" or "tracking") wrote.</summary>
    private static List<JsonObject> EventsOf(string dir)
    {
        var full = Path.Combine(Dir, dir);
        if (!Directory.Exists(full))
        {
            return [];
        }

        return Directory.GetFiles(full, "*.json")
            .SelectMany(File.ReadAllLines)
            .Where(line => line.Length > 0)
            .Select(line => JsonNode.Parse(line)!.AsObject())
            .ToList();
    }

    private static Task<JsonObject> EventWith(string dir, string field, string value) =>
        Until($"an event in {dir}", () => Task.FromResult(EventsOf(dir).FirstOrDefault(e => e[field]?.GetValue<string>() == value)));

    private static GOFeatureFlagProvider NewProvider(EvaluationType type) => new(new GOFeatureFlagProviderOptions
    {
        Endpoint = Relay,
        ApiKey = Key,
        EvaluationType = type,
        FlagChangePollingIntervalMs = TimeSpan.FromMilliseconds(200),
        FlushIntervalMs = TimeSpan.FromMilliseconds(200),
    });

    private static async Task<FeatureClient> Client(EvaluationType type)
    {
        await Api.Instance.SetProviderAsync(NewProvider(type));
        return Api.Instance.GetClient();
    }

    [Test]
    public async Task TrackingEventIsWrittenByTheExporter()
    {
        await Publish("flags-v1.yaml", "before");
        var client = await Client(EvaluationType.Remote);
        var key = $"dotnet-checkout-{Stopwatch.GetTimestamp()}";
        var startedSeconds = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        var ctx = EvaluationContext.Builder().SetTargetingKey("dotnet-user-1").Set("email", "dotnet@example.com").Set("age", 31).Build();
        var details = TrackingEventDetails.Builder().SetValue(99.77).Set("currencyCode", "USD").Set("items", 3).Build();

        client.Track(key, ctx, details);

        var got = await EventWith("tracking", "key", key);
        Assert.That(got["creationDate"]!.GetValue<long>(), Is.InRange(startedSeconds, DateTimeOffset.UtcNow.ToUnixTimeSeconds()));
        got.Remove("creationDate");
        // the provider sends the attributes of the details (the numeric value is not one of them); the relay hands the
        // event to the exporter as it got it
        var want = JsonNode.Parse(
            "{\"kind\":\"tracking\",\"contextKind\":\"user\",\"userKey\":\"dotnet-user-1\",\"key\":\"" + key + "\"," +
            "\"evaluationContext\":{\"targetingKey\":\"dotnet-user-1\",\"email\":\"dotnet@example.com\",\"age\":31}," +
            "\"trackingEventDetails\":{\"currencyCode\":\"USD\",\"items\":3}}");
        Assert.That(JsonNode.DeepEquals(got, want), Is.True, got.ToJsonString());
    }

    [Test]
    public async Task EvaluationEventIsWrittenByTheExporter()
    {
        await Publish("flags-v1.yaml", "before");
        var client = await Client(EvaluationType.InProcess);
        var user = $"dotnet-user-{Stopwatch.GetTimestamp()}";

        var details = await client.GetStringDetailsAsync("extras_targeted", "default",
            EvaluationContext.Builder().SetTargetingKey(user).Set("tier", "vip").Build());
        Assert.That(details.Value, Is.EqualTo("vip-plan"));

        var got = await EventWith("features", "userKey", user);
        Assert.That(got["kind"]!.GetValue<string>(), Is.EqualTo("feature"));
        Assert.That(got["contextKind"]!.GetValue<string>(), Is.EqualTo("user"));
        Assert.That(got["key"]!.GetValue<string>(), Is.EqualTo("extras_targeted"));
        Assert.That(got["variation"]!.GetValue<string>(), Is.EqualTo("vip"));
        Assert.That(got["value"]!.GetValue<string>(), Is.EqualTo("vip-plan"));
        Assert.That(got["default"]!.GetValue<bool>(), Is.False);
    }

    [Test]
    public async Task EveryFlagIsEvaluatedInProcessFromTheBulkConfiguration()
    {
        await Publish("flags-v1.yaml", "before");
        var client = await Client(EvaluationType.InProcess);
        var ctx = EvaluationContext.Builder().SetTargetingKey("dotnet-user-3").Set("tier", "std").Build();

        var boolean = await client.GetBooleanDetailsAsync("extras_bool", false, ctx);
        Assert.That((boolean.Value, boolean.Variant, boolean.Reason), Is.EqualTo((true, "On", "STATIC")));
        var str = await client.GetStringDetailsAsync("extras_string", "default", ctx);
        Assert.That((str.Value, str.Variant), Is.EqualTo(("before", "before")));
        var integer = await client.GetIntegerDetailsAsync("extras_int", -1, ctx);
        Assert.That((integer.Value, integer.Variant), Is.EqualTo((42, "answer")));
        var dbl = await client.GetDoubleDetailsAsync("extras_float", -1, ctx);
        Assert.That((dbl.Value, dbl.Variant), Is.EqualTo((1.5, "ratio")));
        var obj = await client.GetObjectDetailsAsync("extras_object", new Value(), ctx);
        Assert.That(obj.Value.AsStructure!.GetValue("name").AsString, Is.EqualTo("semaphore"));
        Assert.That(obj.Value.AsStructure!.GetValue("retries").AsInteger, Is.EqualTo(3));
        Assert.That(obj.Variant, Is.EqualTo("config"));
        var vip = await client.GetStringDetailsAsync("extras_targeted", "default",
            EvaluationContext.Builder().SetTargetingKey("dotnet-user-3").Set("tier", "vip").Build());
        Assert.That((vip.Value, vip.Reason), Is.EqualTo(("vip-plan", "TARGETING_MATCH")));
        Assert.That(await client.GetStringValueAsync("extras_targeted", "default", ctx), Is.EqualTo("standard-plan"));
        var missing = await client.GetStringDetailsAsync("extras_missing", "default", ctx);
        Assert.That((missing.Value, missing.ErrorType), Is.EqualTo(("default", ErrorType.FlagNotFound)));
    }

    [Test]
    public async Task APublishedChangeIsToldAndEvaluated()
    {
        await Publish("flags-v1.yaml", "before");
        var changes = new System.Collections.Concurrent.ConcurrentQueue<string>();
        Api.Instance.AddHandler(ProviderEventTypes.ProviderConfigurationChanged,
            payload => changes.Enqueue(string.Join(",", payload?.FlagsChanged ?? [])));
        var client = await Client(EvaluationType.InProcess);
        var ctx = EvaluationContext.Builder().SetTargetingKey("dotnet-user-4").Build();

        Assert.That(await client.GetStringValueAsync("extras_string", "default", ctx), Is.EqualTo("before"));
        var known = changes.Count;

        await Publish("flags-v2.yaml", "after");
        await Until("the provider to tell the change", () => Task.FromResult(changes.Count > known ? "told" : null));

        // the provider tells that the configuration changed, and not which flags
        Assert.That(changes.Skip(known).ToArray(), Is.EqualTo(new[] { string.Empty }));
        var after = await client.GetStringDetailsAsync("extras_string", "default", ctx);
        Assert.That((after.Value, after.Variant), Is.EqualTo(("after", "after")));
        Assert.That(await client.GetIntegerValueAsync("extras_int", -1, ctx), Is.EqualTo(42));
    }
}
