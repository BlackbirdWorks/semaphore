package org.gofeatureflag.integrationtests;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.openfeature.contrib.providers.gofeatureflag.GoFeatureFlagProvider;
import dev.openfeature.contrib.providers.gofeatureflag.GoFeatureFlagProviderOptions;
import dev.openfeature.contrib.providers.gofeatureflag.bean.EvaluationType;
import dev.openfeature.sdk.Client;
import dev.openfeature.sdk.EventDetails;
import dev.openfeature.sdk.FlagEvaluationDetails;
import dev.openfeature.sdk.ImmutableContext;
import dev.openfeature.sdk.MutableContext;
import dev.openfeature.sdk.MutableTrackingEventDetails;
import dev.openfeature.sdk.OpenFeatureAPI;
import dev.openfeature.sdk.Value;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The tests of this class run against the extras relay (bootstrap-extras.yaml, started by integration_tests.sh): it has
 * exporters that write the batches they get to a directory, and a store the tests change with extras/publish.sh. The
 * suite of this provider has its own flag set ("java", API key "extras-java").
 */
public class ExtrasTests {
    private static final String SET = "java";
    private static final String KEY = "extras-java";
    private static final long WAIT_MS = 30_000;
    private static final long POLL_MS = 50;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final Path EXTRAS = Path.of("..", "extras").toAbsolutePath().normalize();
    // a missing variable fails the suite: the extras relay is started by integration_tests.sh
    private static final String RELAY = required("PROVIDER_EXTRAS_URL");
    private static final Path DIR = Path.of(required("PROVIDER_EXTRAS_DIR"));

    private static String required(String name) {
        String value = System.getenv(name);
        assertNotNull(value, name + " is required (integration_tests.sh sets it)");
        return value;
    }

    @AfterEach
    void shutdown() {
        OpenFeatureAPI.getInstance().shutdown();
    }

    /** Polls the supplier until it returns a value, and fails after the bound. */
    private static <T> T until(String what, Supplier<T> check) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT_MS * 1_000_000;
        while (true) {
            T got = check.get();
            if (got != null) {
                return got;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(POLL_MS);
        }
    }

    /** Writes a generation of the flag set of this suite and waits until the relay serves it. */
    private static void publish(String file, String wantString) throws Exception {
        Process process = new ProcessBuilder(EXTRAS.resolve("publish.sh").toString(), DIR.resolve("store").toString(), SET,
                EXTRAS.resolve(file).toString()).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes());
        assertEquals(0, process.waitFor(), output);
        until("the relay to serve " + file, () -> {
            try {
                HttpResponse<String> res = HTTP.send(HttpRequest.newBuilder(URI.create(RELAY + "/ofrep/v1/evaluate/flags/extras_string"))
                        .timeout(Duration.ofSeconds(2)).header("X-API-Key", KEY).header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"context\":{\"targetingKey\":\"probe\"}}")).build(),
                        HttpResponse.BodyHandlers.ofString());
                return wantString.equals(JSON.readTree(res.body()).path("value").asText()) ? Boolean.TRUE : null;
            } catch (IOException e) {
                return null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        });
    }

    /** The documents the exporter of that directory ("features" or "tracking") wrote. */
    private static List<JsonNode> eventsOf(String dir) {
        Path full = DIR.resolve(dir);
        List<JsonNode> out = new ArrayList<>();
        if (!Files.isDirectory(full)) {
            return out;
        }
        try (Stream<Path> files = Files.list(full)) {
            for (Path file : files.filter(p -> p.toString().endsWith(".json")).toList()) {
                for (String line : Files.readAllLines(file)) {
                    if (!line.isBlank()) {
                        out.add(JSON.readTree(line));
                    }
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return out;
    }

    private static JsonNode eventWith(String dir, String field, String value) throws InterruptedException {
        return until("an event in " + dir, () -> eventsOf(dir).stream()
                .filter(event -> value.equals(event.path(field).asText())).findFirst().orElse(null));
    }

    private static GoFeatureFlagProvider provider(EvaluationType type) throws Exception {
        return new GoFeatureFlagProvider(GoFeatureFlagProviderOptions.builder().endpoint(RELAY).apiKey(KEY)
                .evaluationType(type).flagChangePollingIntervalMs(200L).flushIntervalMs(200L).build());
    }

    private static Client client(EvaluationType type) throws Exception {
        OpenFeatureAPI.getInstance().setProviderAndWait(provider(type));
        return OpenFeatureAPI.getInstance().getClient();
    }

    @Test
    void trackingEventIsWrittenByTheExporter() throws Exception {
        publish("flags-v1.yaml", "before");
        Client client = client(EvaluationType.REMOTE);
        String key = "java-checkout-" + System.nanoTime();
        long startedSeconds = System.currentTimeMillis() / 1000;
        MutableContext ctx = new MutableContext("java-user-1").add("email", "java@example.com").add("age", 31);

        client.track(key, ctx, new MutableTrackingEventDetails(99.77).add("currencyCode", "USD").add("items", 3));

        JsonNode got = eventWith("tracking", "key", key);
        assertTrue(got.path("creationDate").asLong() >= startedSeconds);
        assertTrue(got.path("creationDate").asLong() <= System.currentTimeMillis() / 1000);
        ((com.fasterxml.jackson.databind.node.ObjectNode) got).remove("creationDate");
        // the provider sends the attributes of the details (the numeric value is not one of them); the relay hands the
        // event to the exporter as it got it
        JsonNode want = JSON.readTree("{\"kind\":\"tracking\",\"contextKind\":\"user\",\"userKey\":\"java-user-1\",\"key\":\""
                + key + "\",\"evaluationContext\":{\"targetingKey\":\"java-user-1\",\"email\":\"java@example.com\",\"age\":31},"
                + "\"trackingEventDetails\":{\"currencyCode\":\"USD\",\"items\":3}}");
        assertEquals(want, got);
    }

    @Test
    void evaluationEventIsWrittenByTheExporter() throws Exception {
        publish("flags-v1.yaml", "before");
        Client client = client(EvaluationType.IN_PROCESS);
        String user = "java-user-" + System.nanoTime();

        FlagEvaluationDetails<String> details = client.getStringDetails("extras_targeted", "default",
                new MutableContext(user).add("tier", "vip"));
        assertEquals("vip-plan", details.getValue());

        JsonNode got = eventWith("features", "userKey", user);
        assertEquals("feature", got.path("kind").asText());
        assertEquals("user", got.path("contextKind").asText());
        assertEquals("extras_targeted", got.path("key").asText());
        assertEquals("vip", got.path("variation").asText());
        assertEquals("vip-plan", got.path("value").asText());
        assertEquals(false, got.path("default").asBoolean());
    }

    @Test
    void everyFlagIsEvaluatedInProcessFromTheBulkConfiguration() throws Exception {
        publish("flags-v1.yaml", "before");
        Client client = client(EvaluationType.IN_PROCESS);
        MutableContext ctx = new MutableContext("java-user-3").add("tier", "std");

        FlagEvaluationDetails<Boolean> bool = client.getBooleanDetails("extras_bool", false, ctx);
        assertEquals(List.of(true, "On", "STATIC"), List.of(bool.getValue(), bool.getVariant(), bool.getReason()));
        FlagEvaluationDetails<String> str = client.getStringDetails("extras_string", "default", ctx);
        assertEquals(List.of("before", "before"), List.of(str.getValue(), str.getVariant()));
        FlagEvaluationDetails<Integer> integer = client.getIntegerDetails("extras_int", -1, ctx);
        assertEquals(List.of(42, "answer"), List.of(integer.getValue(), integer.getVariant()));
        FlagEvaluationDetails<Double> dbl = client.getDoubleDetails("extras_float", -1.0, ctx);
        assertEquals(List.of(1.5, "ratio"), List.of(dbl.getValue(), dbl.getVariant()));
        FlagEvaluationDetails<Value> obj = client.getObjectDetails("extras_object", new Value(), ctx);
        assertEquals("semaphore", obj.getValue().asStructure().getValue("name").asString());
        assertEquals(3, obj.getValue().asStructure().getValue("retries").asInteger());
        assertEquals("config", obj.getVariant());
        FlagEvaluationDetails<String> vip = client.getStringDetails("extras_targeted", "default",
                new MutableContext("java-user-3").add("tier", "vip"));
        assertEquals(List.of("vip-plan", "TARGETING_MATCH"), List.of(vip.getValue(), vip.getReason()));
        assertEquals("standard-plan", client.getStringValue("extras_targeted", "default", ctx));
        FlagEvaluationDetails<String> missing = client.getStringDetails("extras_missing", "default", ctx);
        assertEquals(List.of("default", "FLAG_NOT_FOUND"), List.of(missing.getValue(), missing.getErrorCode().name()));
    }

    @Test
    void aPublishedChangeIsToldAndEvaluated() throws Exception {
        publish("flags-v1.yaml", "before");
        List<List<String>> changes = new CopyOnWriteArrayList<>();
        OpenFeatureAPI.getInstance().onProviderConfigurationChanged((EventDetails details) ->
                changes.add(details.getFlagsChanged() == null ? List.of() : List.copyOf(details.getFlagsChanged())));
        Client client = client(EvaluationType.IN_PROCESS);
        ImmutableContext ctx = new ImmutableContext("java-user-4", Map.of());

        assertEquals("before", client.getStringValue("extras_string", "default", ctx));
        int known = changes.size();

        publish("flags-v2.yaml", "after");
        until("the provider to tell the change", () -> changes.size() > known ? Boolean.TRUE : null);

        assertEquals(List.of(List.of("extras_string")), changes.subList(known, changes.size()));
        FlagEvaluationDetails<String> after = client.getStringDetails("extras_string", "default", ctx);
        assertEquals(List.of("after", "after"), List.of(after.getValue(), after.getVariant()));
        assertEquals(42, client.getIntegerValue("extras_int", -1, ctx));
    }
}
