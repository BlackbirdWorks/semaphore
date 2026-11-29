package dev.semaphore.ofreptests;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reader of the language neutral files of ../ofrep-scenarios (see its README). */
final class Scenarios {
    static final Path DIR = Path.of(System.getProperty("ofrep.scenarios", "../ofrep-scenarios")).toAbsolutePath().normalize();
    static final String API_KEY = "authorized_token";
    private static final ObjectMapper JSON = new ObjectMapper();
    // a field this runner does not know is an error: it would be skipped without anybody noticing
    private static final Set<String> FIELDS = Set.of(
            "name", "flag", "context", "status", "body", "bulk", "absent", "metadata", "absentMetadata", "source", "basis");

    private Scenarios() {
    }

    /** One entry of scenarios.json. */
    record Scenario(String name, String flag, Map<String, Object> context, Map<String, Object> body,
                    Map<String, Object> metadata, List<String> absentMetadata) {
    }

    @SuppressWarnings("unchecked")
    static List<Scenario> load() throws IOException {
        JsonNode file = JSON.readTree(Files.readString(DIR.resolve("scenarios.json")));
        List<Scenario> out = new ArrayList<>();
        for (JsonNode node : file.get("scenarios")) {
            for (Iterator<String> names = node.fieldNames(); names.hasNext();) {
                String field = names.next();
                if (!FIELDS.contains(field)) {
                    throw new IllegalStateException("scenario " + node.get("name").asText() + ": unknown field " + field);
                }
            }
            List<String> absent = new ArrayList<>();
            node.path("absentMetadata").forEach(item -> absent.add(item.asText()));
            out.add(new Scenario(
                    node.get("name").asText(),
                    node.get("flag").asText(),
                    JSON.convertValue(node.get("context"), Map.class),
                    JSON.convertValue(node.get("body"), Map.class),
                    node.has("metadata") ? JSON.convertValue(node.get("metadata"), Map.class) : null,
                    absent));
        }
        return out;
    }

    static String flagsYaml() throws IOException {
        return Files.readString(DIR.resolve("flags.yaml"));
    }
}
