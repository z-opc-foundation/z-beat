package com.zifang.z.beat;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 3.0 输出侧：z-search bulk、HTTP gzip、多输出独立（互不拖累/重复/独立盘存）。 */
class OutputV3Test {

    @TempDir
    Path dir;

    @AfterEach
    void clearProps() {
        System.clearProperty("Z_SEARCH_API_KEY");
    }

    private static void await(BooleanSupplier cond, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(20);
        }
        assertTrue(cond.getAsBoolean(), "条件在 " + timeoutMs + "ms 内未满足");
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static Map<String, Object> rootWithOutputs(String id, List<Object> outputs) {
        Map<String, Object> root = TestConfigs.root(id, 14300);
        root.remove("output");
        root.put("outputs", outputs);
        root.put("registry", Map.of("path", "")); // 占位，调用方覆盖
        for (Object o : outputs) {
            @SuppressWarnings("unchecked")
            Map<String, Object> m = (Map<String, Object>) o;
            m.putIfAbsent("flushIntervalMs", 20);
            m.putIfAbsent("batchSize", 64);
            m.putIfAbsent("retryBackoffMs", 50);
            m.putIfAbsent("maxRetryBackoffMs", 200);
        }
        return root;
    }

    @Test
    void search输出走bulk接口并带ApiKey认证() throws Exception {
        System.setProperty("Z_SEARCH_API_KEY", "test-search-key");
        Path log = dir.resolve("search.log");
        Files.writeString(log, "search line one\n");
        AtomicReference<String> auth = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        List<String> bodies = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/_bulk", exchange -> {
            auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            path.set(exchange.getRequestURI().getPath());
            bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] resp = "{\"errors\":false,\"items\":[]}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            Map<String, Object> search = new LinkedHashMap<>();
            search.put("type", "search");
            search.put("id", "search-out");
            search.put("url", "http://127.0.0.1:" + port);
            search.put("index", "z-beat-logs");
            Map<String, Object> root = rootWithOutputs("search-e2e", List.of(search));
            root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));
            Map<String, Object> in = TestConfigs.addInput(root, "app", List.of(log.toString()));
            in.put("fields", Map.of("service", "order"));

            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                await(() -> !bodies.isEmpty(), 5000);
                assertEquals("/_bulk", path.get());
                assertEquals("ApiKey test-search-key", auth.get());
                String body = bodies.get(0);
                assertTrue(body.contains("{\"index\":{\"_index\":\"z-beat-logs\"}}"), body);
                assertTrue(body.contains("\"message\":\"search line one\""), body);
                assertTrue(body.contains("\"service\":\"order\""), body);
                assertTrue(body.contains("\"@timestamp\":"), body);
                assertTrue(body.contains("\"timestampMillis\":"), body);
            } finally {
                agent.stop();
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void http输出支持gzip压缩请求体() throws Exception {
        Path log = dir.resolve("gzip.log");
        Files.writeString(log, "gzip body line\n");
        AtomicReference<String> encoding = new AtomicReference<>();
        List<String> bodies = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ingest", exchange -> {
            encoding.set(exchange.getRequestHeaders().getFirst("Content-Encoding"));
            byte[] raw = exchange.getRequestBody().readAllBytes();
            if ("gzip".equals(encoding.get())) {
                try (GZIPInputStream gz = new GZIPInputStream(new ByteArrayInputStream(raw))) {
                    ByteArrayOutputStream bos = new ByteArrayOutputStream();
                    byte[] buf = new byte[1024];
                    int n;
                    while ((n = gz.read(buf)) > 0) {
                        bos.write(buf, 0, n);
                    }
                    bodies.add(bos.toString(StandardCharsets.UTF_8));
                }
            } else {
                bodies.add(new String(raw, StandardCharsets.UTF_8));
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            Map<String, Object> http = new LinkedHashMap<>();
            http.put("type", "http");
            http.put("id", "http-gzip");
            http.put("url", "http://127.0.0.1:" + server.getAddress().getPort() + "/ingest");
            http.put("compression", "gzip");
            Map<String, Object> root = rootWithOutputs("gzip-e2e", List.of(http));
            root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));
            TestConfigs.addInput(root, "app", List.of(log.toString()));
            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                await(() -> !bodies.isEmpty(), 5000);
                assertEquals("gzip", encoding.get());
                assertTrue(bodies.get(0).contains("gzip body line"), bodies.get(0));
            } finally {
                agent.stop();
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 多输出独立一个挂掉不拖累健康输出也不重复投递() throws Exception {
        Path log = dir.resolve("multi.log");
        Files.writeString(log, "line-1\nline-2\nline-3\n");
        int deadPort = freePort();
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            Map<String, Object> observer = new LinkedHashMap<>();
            observer.put("type", "observer");
            observer.put("id", "observer-0");
            observer.put("host", "127.0.0.1");
            observer.put("port", collector.port());
            observer.put("authTokenEnv", "");
            observer.put("heartbeatIntervalMs", 100);
            Map<String, Object> deadHttp = new LinkedHashMap<>();
            deadHttp.put("type", "http");
            deadHttp.put("id", "http-dead");
            deadHttp.put("url", "http://127.0.0.1:" + deadPort + "/ingest");
            deadHttp.put("connectTimeoutMs", 200);
            Map<String, Object> root = rootWithOutputs("multi-out", List.of(observer, deadHttp));
            root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));
            Map<String, Object> spool = new LinkedHashMap<>();
            spool.put("enabled", true);
            spool.put("path", dir.resolve("data/spool").toString());
            spool.put("maxBytes", 1024 * 1024);
            spool.put("maxBatches", 100);
            root.put("spool", spool);
            TestConfigs.addInput(root, "app", List.of(log.toString()));

            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                List<com.zifang.z.observer.core.model.LogEvent> got = collector.awaitEvents(3, 5000);
                assertEquals(3, got.size());
                // 再等一会儿：挂掉的输出持续失败重试，但健康输出不应收到重复事件
                Thread.sleep(500);
                assertEquals(3, collector.events.size(), "健康输出不应因另一输出失败而收到重复批次");
                BeatStats stats = agent.stats();
                assertEquals(3, stats.output("observer-0").sentEvents());
                assertTrue(stats.output("http-dead").sendFailures() > 0);
                assertTrue(stats.output("http-dead").queueDepth() >= 0);
                // 失败输出的批次进入它自己的盘存目录，不占用健康输出的目录
                Path deadSpool = dir.resolve("data/spool/http-dead");
                await(() -> {
                    try (java.util.stream.Stream<Path> s = Files.list(deadSpool)) {
                        return s.anyMatch(p -> p.getFileName().toString().startsWith("batch-"));
                    } catch (Exception e) {
                        return false;
                    }
                }, 3000);
                assertTrue(!Files.exists(dir.resolve("data/spool/observer-0"))
                        || Files.list(dir.resolve("data/spool/observer-0")).findAny().isEmpty());
            } finally {
                agent.stop();
            }
            // 停掉后通道输出队列里的残留也落盘到各自己的目录
            assertTrue(agent.stats().output("http-dead").spoolPending() >= 1);
            assertEquals(0, agent.stats().output("observer-0").spoolPending());
        }
    }

}
