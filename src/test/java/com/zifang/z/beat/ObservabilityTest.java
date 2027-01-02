package com.zifang.z.beat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 状态口 3.0：/metrics Prometheus 曝光、/config 脱敏摘要、/health degraded、/stats 分输出明细。 */
class ObservabilityTest {

    @TempDir
    Path dir;

    private static void await(BooleanSupplier cond, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(20);
        }
        assertTrue(cond.getAsBoolean(), "条件在 " + timeoutMs + "ms 内未满足");
    }

    private static String get(int port, String path) throws Exception {
        HttpResponse<String> resp = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, resp.statusCode(), path);
        return resp.body();
    }

    @Test
    void metrics与config与stats分输出明细() throws Exception {
        Path log = dir.resolve("metric.log");
        Files.writeString(log, "metric line\n");
        Path out = dir.resolve("metric.ndjson");
        Map<String, Object> root = TestConfigs.root("obs", 14300);
        root.remove("output");
        Map<String, Object> http = new LinkedHashMap<>();
        http.put("enabled", true);
        http.put("host", "127.0.0.1");
        http.put("port", 0);
        root.put("http", http);
        Map<String, Object> file = new LinkedHashMap<>();
        file.put("type", "file");
        file.put("id", "file-out");
        file.put("path", out.toString());
        file.put("flushIntervalMs", 20);
        root.put("outputs", List.of(file));
        root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));
        TestConfigs.addInput(root, "app", List.of(log.toString()));

        BeatAgent agent = new BeatAgent(TestConfigs.config(root));
        agent.start();
        try {
            int port = agent.statusPort();
            assertTrue(port > 0);
            await(() -> Files.exists(out) && agent.stats().output("file-out").sentEvents() >= 1, 5000);
            String metrics = get(port, "/metrics");
            assertTrue(metrics.contains("# TYPE z_beat_uptime_seconds gauge"), metrics);
            assertTrue(metrics.contains("z_beat_output_events_sent_total{output=\"file-out\"} 1"), metrics);
            assertTrue(metrics.contains("z_beat_output_queue_depth{output=\"file-out\"}"), metrics);
            assertTrue(metrics.contains("z_beat_output_spool_pending_batches{output=\"file-out\"}"), metrics);
            assertTrue(metrics.contains("z_beat_output_healthy{output=\"file-out\"} 1"), metrics);
            assertTrue(metrics.contains("z_beat_events_read_total "), metrics);

            String health = get(port, "/health");
            assertTrue(health.contains("\"status\":\"up\""), health);
            assertTrue(health.contains("\"healthy\":true"), health);

            String stats = get(port, "/stats");
            assertTrue(stats.contains("\"outputs\""), stats);
            assertTrue(stats.contains("\"file-out\""), stats);
            assertTrue(stats.contains("\"sentEvents\":1"), stats);

            String config = get(port, "/config");
            assertTrue(config.contains("\"instanceId\":\"obs\""), config);
            assertTrue(config.contains("\"file-out\""), config);
            assertTrue(config.contains("\"processors\":0"), config);

            String info = get(port, "/");
            assertTrue(info.contains("\"version\":\"3.0.0\""), info);
            assertTrue(info.contains("/metrics"), info);
        } finally {
            agent.stop();
        }
    }

    @Test
    void 输出连续失败时health变为degraded() throws Exception {
        int deadPort;
        try (ServerSocket s = new ServerSocket(0)) {
            deadPort = s.getLocalPort();
        }
        Path log = dir.resolve("fail.log");
        Map<String, Object> root = TestConfigs.root("obs-degraded", 14300);
        @SuppressWarnings("unchecked")
        Map<String, Object> out = (Map<String, Object>) root.get("output");
        out.put("port", deadPort);
        out.put("retryBackoffMs", 5000);
        out.put("maxRetryBackoffMs", 5000);
        Map<String, Object> http = new LinkedHashMap<>();
        http.put("enabled", true);
        http.put("host", "127.0.0.1");
        http.put("port", 0);
        root.put("http", http);
        root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));
        Map<String, Object> spool = new LinkedHashMap<>();
        spool.put("enabled", false);
        root.put("spool", spool);
        TestConfigs.addInput(root, "app", List.of(log.toString()));

        BeatAgent agent = new BeatAgent(TestConfigs.config(root));
        agent.start();
        try {
            int port = agent.statusPort();
            Thread.sleep(200);
            Files.writeString(log, "will fail to send\n");
            await(() -> agent.stats().output("observer-0").sendFailures() > 0, 5000);
            String health = get(port, "/health");
            assertTrue(health.contains("\"status\":\"degraded\""), health);
            assertTrue(health.contains("\"healthy\":false"), health);
            assertTrue(health.contains("\"consecutiveFailures\""), health);
            String metrics = get(port, "/metrics");
            assertTrue(metrics.contains("z_beat_output_healthy{output=\"observer-0\"} 0"), metrics);
        } finally {
            agent.stop();
        }
    }
}
