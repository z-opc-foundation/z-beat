package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.observer.core.model.LogEvent;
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
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BeatAgentIntegrationTest {

    @TempDir
    Path dir;

    private Path tokenFile;

    private Map<String, Object> configRoot(int port, Path log) throws Exception {
        Map<String, Object> root = TestConfigs.root("agent-it", port);
        @SuppressWarnings("unchecked")
        Map<String, Object> output = (Map<String, Object>) root.get("output");
        output.put("authTokenFile", tokenFile.toString());
        output.put("batchSize", 16);
        output.put("flushIntervalMs", 40);
        output.put("retryBackoffMs", 40);
        output.put("maxRetryBackoffMs", 160);
        output.put("heartbeatIntervalMs", 120);
        Map<String, Object> registry = new java.util.LinkedHashMap<>();
        registry.put("path", dir.resolve("data/registry.json").toString());
        root.put("registry", registry);
        Map<String, Object> http = new java.util.LinkedHashMap<>();
        http.put("enabled", true);
        http.put("host", "127.0.0.1");
        http.put("port", 0);
        root.put("http", http);
        Map<String, Object> in = TestConfigs.addInput(root, "app", List.of(log.toString()));
        in.put("fields", Map.of("service", "it"));
        return root;
    }

    @Test
    void 端到端采集发送鉴权心跳状态口与重启不重读() throws Exception {
        tokenFile = dir.resolve("token");
        Files.write(tokenFile, "it-token".getBytes(StandardCharsets.UTF_8));
        Path log = dir.resolve("app.log");
        Files.write(log, "first-1\nfirst-2\n".getBytes(StandardCharsets.UTF_8));

        List<LogEvent> all = new ArrayList<>();
        try (FakeCollector collector = new FakeCollector(0, "it-token").start()) {
            BeatConfig config = TestConfigs.config(configRoot(collector.port(), log));
            BeatAgent agent = new BeatAgent(config);
            agent.start();
            try {
                all.addAll(collector.awaitEvents(2, 4000));
                assertEquals(2, all.size());
                assertEquals("first-1", all.get(0).message());
                assertEquals("it", all.get(0).fields().get("service"));
                assertEquals(log.toAbsolutePath().normalize().toString(),
                        all.get(0).fields().get("log.file.path"));

                long deadline = System.currentTimeMillis() + 3000;
                while (collector.heartbeats.get() < 1 && System.currentTimeMillis() < deadline) {
                    Thread.sleep(30);
                }
                assertTrue(collector.heartbeats.get() >= 1, "应周期发送心跳");
                assertTrue(collector.authOk.get() >= 1, "应完成 AUTH 握手");

                // 等位点落盘
                long until = System.currentTimeMillis() + 3000;
                while (System.currentTimeMillis() < until) {
                    var entry = agent.registry().entry(log.toString());
                    if (entry != null && entry.offset == Files.size(log)) break;
                    Thread.sleep(30);
                }
                assertEquals(Files.size(log), agent.registry().entry(log.toString()).offset);

                // 状态口
                HttpClient http = HttpClient.newHttpClient();
                HttpResponse<String> stats = http.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + agent.statusPort() + "/stats")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, stats.statusCode());
                assertTrue(stats.body().contains("\"sentEvents\""), stats.body());
                HttpResponse<String> health = http.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + agent.statusPort() + "/health")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, health.statusCode());
                assertTrue(health.body().contains("\"status\":\"up\""), health.body());
                HttpResponse<String> root = http.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + agent.statusPort() + "/")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertTrue(root.body().contains("\"name\":\"z-beat\""), root.body());
                assertTrue(agent.stats().sentEvents() >= 2);
            } finally {
                agent.stop();
            }

            // 重启：追加一条新日志，只应发新行，不重读旧行
            Files.write(log, "first-3\n".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);
            BeatAgent agent2 = new BeatAgent(TestConfigs.config(configRoot(collector.port(), log)));
            agent2.start();
            try {
                all = collector.awaitEvents(3, 4000);
                assertEquals(3, all.size());
                assertEquals("first-3", all.get(2).message());
                Thread.sleep(250);
                assertEquals(3, collector.events.size(), "重启后不应重复发送历史事件");
            } finally {
                agent2.stop();
            }
        }
    }

    @Test
    void 收端晚起时重试退避并在可用后补发() throws Exception {
        tokenFile = dir.resolve("token");
        Files.write(tokenFile, "retry-token".getBytes(StandardCharsets.UTF_8));
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        Path log = dir.resolve("retry.log");
        Files.write(log, "must-deliver-1\nmust-deliver-2\n".getBytes(StandardCharsets.UTF_8));
        BeatConfig config = TestConfigs.config(configRoot(port, log));
        BeatAgent agent = new BeatAgent(config);
        agent.start();
        try {
            long deadline = System.currentTimeMillis() + 3000;
            while (System.currentTimeMillis() < deadline
                    && (agent.stats().sendFailures() == 0 || agent.stats().retries() == 0)) {
                Thread.sleep(30);
            }
            assertTrue(agent.stats().sendFailures() > 0, "收端未起时应记录发送失败");
            assertTrue(agent.stats().retries() > 0, "应进入重试退避");

            try (FakeCollector collector = new FakeCollector(port, "retry-token").start()) {
                List<LogEvent> events = collector.awaitEvents(2, 6000);
                assertEquals(2, events.size());
                assertEquals("must-deliver-1", events.get(0).message());
                assertEquals("must-deliver-2", events.get(1).message());
                // 成功后位点推进到文件末尾
                long until = System.currentTimeMillis() + 3000;
                while (System.currentTimeMillis() < until) {
                    var e = agent.registry().entry(log.toString());
                    if (e != null && e.offset == Files.size(log)) break;
                    Thread.sleep(30);
                }
                assertEquals(Files.size(log), agent.registry().entry(log.toString()).offset);
            }
        } finally {
            agent.stop();
        }
    }

    @Test
    void 多行日志发送整条记录且半行不丢() throws Exception {
        tokenFile = dir.resolve("token");
        Files.write(tokenFile, "ml-token".getBytes(StandardCharsets.UTF_8));
        Path log = dir.resolve("multi.log");
        Files.write(log, ("2026-12-19 10:00:00 ERROR boom\n"
                + "  at demo.Foo(Foo.java:1)\n"
                + "2026-12-19 10:00:01 INFO done\n").getBytes(StandardCharsets.UTF_8));
        Map<String, Object> root = configRoot(14300, log);
        @SuppressWarnings("unchecked")
        List<Object> inputs = (List<Object>) root.get("inputs");
        @SuppressWarnings("unchecked")
        Map<String, Object> in = (Map<String, Object>) inputs.get(0);
        Map<String, Object> ml = new java.util.LinkedHashMap<>();
        ml.put("pattern", "^\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}");
        ml.put("negate", false);
        ml.put("maxLines", 10);
        ml.put("timeoutMs", 150);
        in.put("multiline", ml);

        try (FakeCollector collector = new FakeCollector(0, "ml-token").start()) {
            @SuppressWarnings("unchecked")
            Map<String, Object> output = (Map<String, Object>) root.get("output");
            output.put("port", collector.port());
            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                List<LogEvent> got = collector.awaitEvents(2, 4000);
                assertEquals(2, got.size());
                assertEquals("2026-12-19 10:00:00 ERROR boom\n  at demo.Foo(Foo.java:1)", got.get(0).message());
                assertEquals("2026-12-19 10:00:01 INFO done", got.get(1).message());
            } finally {
                agent.stop();
            }
        }
    }
}
