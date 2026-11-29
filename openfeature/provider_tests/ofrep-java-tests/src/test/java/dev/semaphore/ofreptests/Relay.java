package dev.semaphore.ofreptests;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;

/** The relay under test: the real binary, a file store with flags.yaml served to the key Scenarios.API_KEY. */
final class Relay implements AutoCloseable {
    private static final long READY_TIMEOUT_MS = 20_000;
    private static final long POLL_MS = 50;
    private static final int START_ATTEMPTS = 3;
    private static final long STOP_TIMEOUT_S = 10;

    private final Process process;
    private final Path work;
    private final StringBuffer log = new StringBuffer();
    final String url;

    private Relay(Process process, Path work, String url) {
        this.process = process;
        this.work = work;
        this.url = url;
    }

    static Path binary() {
        String bin = System.getenv("RELAY_BIN");
        return bin != null && !bin.isEmpty() ? Path.of(bin) : Scenarios.DIR.resolve("../../../out/bin/semaphore").normalize();
    }

    /** Start on a free port; a relay that exited first (the port was taken after the probe) is started again. */
    static Relay start(String flagsYaml) throws Exception {
        Exception last = null;
        for (int attempt = 0; attempt < START_ATTEMPTS; attempt++) {
            try {
                return startOnce(flagsYaml);
            } catch (RelayExited e) {
                last = e;
            }
        }
        throw last;
    }

    private static final class RelayExited extends Exception {
        RelayExited(String message) {
            super(message);
        }
    }

    private static Relay startOnce(String flagsYaml) throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            port = socket.getLocalPort();
        }
        Path work = Files.createTempDirectory("ofrep-relay-");
        Path store = work.resolve("store");
        writeStore(store, flagsYaml);
        String bootstrap = Files.readString(Scenarios.DIR.resolve("../bootstrap.yaml"))
                .replace("address: \":1031\"", "address: \"127.0.0.1:" + port + "\"")
                .replace("path: ./openfeature/provider_tests/store", "path: " + store)
                .replace("pollInterval: 1s", "pollInterval: 1h");
        Path cfg = work.resolve("bootstrap.yaml");
        Files.writeString(cfg, bootstrap);
        Process process = new ProcessBuilder(binary().toString(), "--config", cfg.toString())
                .redirectErrorStream(true).start();
        Relay relay = new Relay(process, work, "http://127.0.0.1:" + port);
        Thread reader = new Thread(() -> {
            try (BufferedReader in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = in.readLine()) != null) {
                    relay.log.append(line).append('\n');
                }
            } catch (IOException e) {
                relay.log.append("log reader: ").append(e).append('\n');
            }
        });
        reader.setDaemon(true);
        reader.start();

        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(READY_TIMEOUT_MS);
        while (true) {
            if (!process.isAlive()) {
                relay.cleanup();
                throw new RelayExited("relay exited (" + process.exitValue() + "): " + relay.log);
            }
            // /readyz answers for this process only once it logged the address it listens on (another process may
            // hold the port this one failed to bind), and it is still running
            if (relay.log.toString().contains("\"address\":\"127.0.0.1:" + port + "\"") && ready(client, relay.url)
                    && process.isAlive()) {
                return relay;
            }
            if (System.nanoTime() > deadline) {
                process.destroyForcibly().waitFor();
                relay.cleanup();
                throw new IllegalStateException("relay at " + relay.url + " not ready: " + relay.log);
            }
            Thread.sleep(POLL_MS);
        }
    }

    private static boolean ready(HttpClient client, String url) {
        try {
            HttpResponse<Void> res = client.send(HttpRequest.newBuilder(URI.create(url + "/readyz"))
                    .timeout(Duration.ofSeconds(2)).build(), HttpResponse.BodyHandlers.discarding());
            return res.statusCode() == 200;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static String entry(String name, String kind, String key, String sum, int size) {
        return "  - name: " + name + "\n    kind: " + kind + "\n    connection: control\n    key: " + key
                + "\n    format: yaml\n    checksum:\n      algorithm: sha256\n      value: \"" + sum + "\"\n    size: "
                + size + "\n";
    }

    private static String object(Path store, String name, String kind, String content) throws Exception {
        byte[] data = content.getBytes(StandardCharsets.UTF_8);
        String sum = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        String rel = "objects/sha256/" + sum.substring(0, 2) + "/" + sum + ".yaml";
        Path target = store.resolve(rel);
        Files.createDirectories(target.getParent());
        Files.write(target, data);
        return entry(name, kind, rel, sum, data.length);
    }

    private static void writeStore(Path store, String flagsYaml) throws Exception {
        String flagSets = "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n  - name: integration\n"
                + "    sources:\n      - integration-flags\n    apiKeys:\n      - " + Scenarios.API_KEY + "\n";
        String manifest = "apiVersion: semaphore/v1\nkind: Manifest\nchannel: stable\ngeneration: 1\nobjects:\n"
                + object(store, "flagsets", "flagSets", flagSets)
                + object(store, "integration-flags", "flags", flagsYaml);
        Path target = store.resolve("manifests/stable.yaml");
        Files.createDirectories(target.getParent());
        Files.writeString(target, manifest);
    }

    private void cleanup() throws IOException {
        try (var paths = Files.walk(work)) {
            paths.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        }
    }

    /** SIGTERM, then a kill after the bound; a relay that had to be killed fails the suite. */
    @Override
    public void close() throws Exception {
        boolean killed = false;
        if (process.isAlive()) {
            process.destroy();
            if (!process.waitFor(STOP_TIMEOUT_S, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor();
                killed = true;
            }
        }
        cleanup();
        if (killed) {
            throw new IllegalStateException("the relay at " + url + " did not exit " + STOP_TIMEOUT_S
                    + " s after SIGTERM and was killed: " + log);
        }
    }
}
