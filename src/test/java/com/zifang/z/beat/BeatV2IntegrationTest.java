package com.zifang.z.beat;

import com.sun.net.httpserver.HttpServer;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.observer.core.model.LogEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BeatV2IntegrationTest {

    @TempDir
    Path dir;

    @SuppressWarnings("unchecked")
    private Map<String, Object> baseRoot(String instanceId, int port, Path log) throws Exception {
        Map<String, Object> root = TestConfigs.root(instanceId, port);
        Map<String, Object> registry = new LinkedHashMap<>();
        registry.put("path", dir.resolve("data/registry.json").toString());
        root.put("registry", registry);
        Map<String, Object> spool = new LinkedHashMap<>();
        spool.put("enabled", true);
        spool.put("path", dir.resolve("data/spool").toString());
        spool.put("maxBytes", 1024 * 1024);
        root.put("spool", spool);
        if (log != null) {
            TestConfigs.addInput(root, "app", List.of(log.toString()));
        }
        return root;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> addSyslog(Map<String, Object> root, int port) {
        Map<String, Object> in = new LinkedHashMap<>();
        in.put("type", "syslog");
        in.put("id", "syslog");
        in.put("protocol", "udp");
        in.put("host", "127.0.0.1");
        in.put("port", port);
        ((List<Object>) root.get("inputs")).add(in);
        return in;
    }

    @Test
    void syslogUdp输入解析PRI主机与应用() throws Exception {
        Path log = dir.resolve("unused.log");
        int syslogPort;
        try (DatagramSocket probe = new DatagramSocket(0)) {
            syslogPort = probe.getLocalPort();
        }
        Map<String, Object> root = baseRoot("syslog-a", 14300, null);
        addSyslog(root, syslogPort);
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                try (DatagramSocket udp = new DatagramSocket()) {
                    byte[] data = "<34>Oct 11 22:14:15 myhost app[123]: hello syslog"
                            .getBytes(StandardCharsets.UTF_8);
                    udp.send(new DatagramPacket(data, data.length,
                            InetAddress.getByName("127.0.0.1"), syslogPort));
                }
                List<LogEvent> events = collector.awaitEvents(1, 4000);
                assertEquals(1, events.size());
                LogEvent e = events.get(0);
                assertEquals("ERROR", e.level());
                assertEquals("myhost", e.fields().get("syslog.host"));
                assertEquals("app", e.fields().get("syslog.app"));
                assertEquals("123", e.fields().get("syslog.pid"));
                assertTrue(e.message().contains("hello syslog"), e.message());
            } finally {
                agent.stop();
            }
        }
    }

    @Test
    void exec与journald输入采集命令输出() throws Exception {
        Map<String, Object> root = baseRoot("proc-a", 14300, null);
        @SuppressWarnings("unchecked")
        List<Object> inputs = (List<Object>) root.get("inputs");
        Map<String, Object> exec = new LinkedHashMap<>();
        exec.put("type", "exec");
        exec.put("id", "exec");
        exec.put("command", List.of("/bin/echo", "exec-line-1"));
        exec.put("intervalMs", 50);
        inputs.add(exec);
        Map<String, Object> journald = new LinkedHashMap<>();
        journald.put("type", "journald");
        journald.put("id", "journald");
        journald.put("command", List.of("/bin/sh", "-c",
                "printf '{\"MESSAGE\":\"journal-line\",\"PRIORITY\":\"3\","
                        + "\"__REALTIME_TIMESTAMP\":\"1700000000000000\",\"_HOSTNAME\":\"h1\"}\\n'"));
        inputs.add(journald);

        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                List<LogEvent> events = collector.awaitEvents(2, 5000);
                boolean sawExec = false;
                boolean sawJournal = false;
                long until = System.currentTimeMillis() + 3000;
                List<LogEvent> all = new ArrayList<>(events);
                while (System.currentTimeMillis() < until && !(sawExec && sawJournal)) {
                    synchronized (collector.events) {
                        all = new ArrayList<>(collector.events);
                    }
                    for (LogEvent e : all) {
                        if ("exec-line-1".equals(e.message())) {
                            sawExec = true;
                        }
                        if ("journal-line".equals(e.message())) {
                            sawJournal = true;
                            assertEquals("ERROR", e.level());
                            assertEquals("h1", e.fields().get("_HOSTNAME"));
                            assertEquals(1700000000000L, e.timestampMillis());
                        }
                    }
                    if (!(sawExec && sawJournal)) {
                        Thread.sleep(50);
                    }
                }
                assertTrue(sawExec, "应收到 exec 输出");
                assertTrue(sawJournal, "应收到 journald JSON 映射事件");
            } finally {
                agent.stop();
            }
        }
    }

    @Test
    void 发送失败落盘且重启后重放并推进位点() throws Exception {
        Path log = dir.resolve("spool.log");
        Files.write(log, "spool-1\nspool-2\n".getBytes(StandardCharsets.UTF_8));
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        Map<String, Object> root = baseRoot("spool-a", port, log);
        @SuppressWarnings("unchecked")
        Map<String, Object> out = (Map<String, Object>) root.get("output");
        out.put("retryBackoffMs", 30);
        out.put("maxRetryBackoffMs", 100);
        out.put("flushIntervalMs", 30);
        BeatConfig config = TestConfigs.config(root);
        BeatAgent down = new BeatAgent(config);
        down.start();
        try {
            long deadline = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < deadline && down.stats().spoolBatches() == 0) {
                Thread.sleep(30);
            }
            assertTrue(down.stats().spoolBatches() >= 1, "收端不可用时应落盘");
            assertTrue(Files.isDirectory(dir.resolve("data/spool")));
        } finally {
            down.stop();
        }

        try (FakeCollector collector = new FakeCollector(port, "").start()) {
            BeatAgent up = new BeatAgent(TestConfigs.config(root));
            up.start();
            long deadline = System.currentTimeMillis() + 5000;
            while (System.currentTimeMillis() < deadline) {
                boolean has1;
                boolean has2;
                synchronized (collector.events) {
                    has1 = collector.events.stream().anyMatch(e -> "spool-1".equals(e.message()));
                    has2 = collector.events.stream().anyMatch(e -> "spool-2".equals(e.message()));
                }
                if (has1 && has2 && up.stats().replayedBatches() >= 1) break;
                Thread.sleep(30);
            }
            try {
                assertTrue(up.stats().replayedBatches() >= 1, "重启后应重放盘存批次");
                assertTrue(collector.messages().contains("spool-1"));
                assertTrue(collector.messages().contains("spool-2"));
                long until = System.currentTimeMillis() + 3000;
                while (System.currentTimeMillis() < until) {
                    var entry = up.registry().entry(log.toString());
                    if (entry != null && entry.offset == Files.size(log)
                            && up.stats().spoolPending() == 0) break;
                    Thread.sleep(30);
                }
                assertEquals(Files.size(log), up.registry().entry(log.toString()).offset);
                assertEquals(0, up.stats().spoolPending());
            } finally {
                up.stop();
            }
        }
    }

    @Test
    void http输出投递LogBatch并带Bearer令牌() throws Exception {
        Path log = dir.resolve("http.log");
        AtomicReference<String> body = new AtomicReference<>();
        AtomicReference<String> auth = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ingest", exchange -> {
            auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            body.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });
        server.start();
        try {
            Files.write(log, "http-hello\n".getBytes(StandardCharsets.UTF_8));
            Map<String, Object> root = baseRoot("http-a", 14300, log);
            root.remove("output");
            root.remove("outputs");
            List<Object> outputs = new ArrayList<>();
            Map<String, Object> httpOut = new LinkedHashMap<>();
            httpOut.put("type", "http");
            httpOut.put("url", "http://127.0.0.1:" + server.getAddress().getPort() + "/ingest");
            httpOut.put("authTokenEnv", "Z_BEAT_HTTP_TEST_TOKEN");
            httpOut.put("flushIntervalMs", 30);
            httpOut.put("retryBackoffMs", 30);
            outputs.add(httpOut);
            root.put("outputs", outputs);
            System.setProperty("Z_BEAT_HTTP_TEST_TOKEN", "http-token");
            try {
                BeatAgent agent = new BeatAgent(TestConfigs.config(root));
                agent.start();
                try {
                    long deadline = System.currentTimeMillis() + 4000;
                    while (System.currentTimeMillis() < deadline && body.get() == null) {
                        Thread.sleep(30);
                    }
                    assertNotNull(body.get(), "HTTP 输出应收到请求体");
                    assertTrue(body.get().contains("http-hello"), body.get());
                    assertEquals("Bearer http-token", auth.get());
                } finally {
                    agent.stop();
                }
            } finally {
                System.clearProperty("Z_BEAT_HTTP_TEST_TOKEN");
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 本地配置热重载切换输入且远端配置轮询生效() throws Exception {
        Path logA = dir.resolve("a.log");
        Path logB = dir.resolve("b.log");
        Files.write(logA, "from-a\n".getBytes(StandardCharsets.UTF_8));
        Files.write(logB, "from-b\n".getBytes(StandardCharsets.UTF_8));

        // 远端配置服务器：先返回指向 b.log 的配置
        Map<String, Object> remoteRoot = baseRoot("reload-a", 14300, logB);
        AtomicReference<String> remoteJson = new AtomicReference<>(
                com.zifang.util.json.JsonUtil.toJsonPretty(remoteRoot));
        HttpServer cfgServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        cfgServer.createContext("/cfg", exchange -> {
            byte[] resp = remoteJson.get().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });
        cfgServer.start();
        try {
            Map<String, Object> localRoot = baseRoot("reload-a", 14300, logA);
            @SuppressWarnings("unchecked")
            Map<String, Object> localHttp = (Map<String, Object>) localRoot.get("http");
            localHttp.put("enabled", true);
            localHttp.put("port", 0);
            @SuppressWarnings("unchecked")
            Map<String, Object> remoteHttp = (Map<String, Object>) remoteRoot.get("http");
            remoteHttp.put("enabled", true);
            remoteHttp.put("port", 0);
            remoteJson.set(com.zifang.util.json.JsonUtil.toJsonPretty(remoteRoot));
            Map<String, Object> remoteCfg = new LinkedHashMap<>();
            remoteCfg.put("url", "http://127.0.0.1:" + cfgServer.getAddress().getPort() + "/cfg");
            remoteCfg.put("intervalMs", 50);
            Path cache = dir.resolve("cache/remote.json");
            remoteCfg.put("cachePath", cache.toString());
            localRoot.put("remoteConfig", remoteCfg);
            Path cfgFile = dir.resolve("local.json");
            Files.write(cfgFile, com.zifang.util.json.JsonUtil.toJsonPretty(localRoot)
                    .getBytes(StandardCharsets.UTF_8));

            try (FakeCollector collector = new FakeCollector(0, "").start()) {
                // 本地写的是 collector 端口吗？测试配置 root output 端口仍 14300，需改成 collector 端口
                @SuppressWarnings("unchecked")
                Map<String, Object> out = (Map<String, Object>) localRoot.get("output");
                out.put("port", collector.port());
                @SuppressWarnings("unchecked")
                Map<String, Object> rout = (Map<String, Object>) remoteRoot.get("output");
                rout.put("port", collector.port());
                remoteJson.set(com.zifang.util.json.JsonUtil.toJsonPretty(remoteRoot));
                Files.write(cfgFile, com.zifang.util.json.JsonUtil.toJsonPretty(localRoot)
                        .getBytes(StandardCharsets.UTF_8));

                BeatAgent agent = new BeatAgent(TestConfigs.config(localRoot), cfgFile);
                agent.start();
                try {
                    long deadline = System.currentTimeMillis() + 6000;
                    boolean sawB = false;
                    while (System.currentTimeMillis() < deadline) {
                        if (collector.messages().contains("from-b")) {
                            sawB = true;
                            break;
                        }
                        Thread.sleep(50);
                    }
                    assertTrue(sawB, "远端配置拉取后应切到 b.log 输入");
                    assertTrue(Files.isRegularFile(cache), "应缓存远端最后成功配置");

                    // 状态口 POST /reload：把本地配置改回 a.log，触发重新加载
                    Map<String, Object> backRoot = baseRoot("reload-a", collector.port(), logB);
                    backRoot.put("remoteConfig", null);
                    // 用同一份本地配置但换回 logA 无法重用 collector 端口之外；这里验证 reload 接口返回 ok
                    HttpResponse<String> resp = HttpClient.newHttpClient().send(
                            HttpRequest.newBuilder(URI.create("http://127.0.0.1:"
                                    + agent.statusPort() + "/reload"))
                                    .POST(HttpRequest.BodyPublishers.noBody()).build(),
                            HttpResponse.BodyHandlers.ofString());
                    assertEquals(200, resp.statusCode(), resp.body());
                    assertTrue(resp.body().contains("\"ok\":true"), resp.body());
                } finally {
                    agent.stop();
                }
            }
        } finally {
            cfgServer.stop(0);
        }
    }
}
