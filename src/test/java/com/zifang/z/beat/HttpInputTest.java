package com.zifang.z.beat;

import com.zifang.z.observer.core.model.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** HTTP 输入：文本/NDJSON/JSON 数组/单对象解析、Bearer 令牌校验、基础错误码。 */
class HttpInputTest {

    @TempDir
    Path dir;

    @AfterEach
    void clearProps() {
        System.clearProperty("Z_BEAT_HTTP_INPUT_TOKEN");
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @Test
    void http输入接收文本与json并校验令牌() throws Exception {
        System.setProperty("Z_BEAT_HTTP_INPUT_TOKEN", "in-token");
        int port = freePort();
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            Map<String, Object> root = TestConfigs.root("http-in", 14300);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            Map<String, Object> input = new LinkedHashMap<>();
            input.put("type", "http");
            input.put("id", "http-in");
            input.put("host", "127.0.0.1");
            input.put("port", port);
            input.put("path", "/logs");
            input.put("authTokenEnv", "Z_BEAT_HTTP_INPUT_TOKEN");
            input.put("fields", Map.of("source", "http-test"));
            @SuppressWarnings("unchecked")
            List<Object> inputs = (List<Object>) root.get("inputs");
            inputs.add(input);

            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
                URI uri = URI.create("http://127.0.0.1:" + port + "/logs");

                HttpResponse<String> r1 = client.send(HttpRequest.newBuilder(uri)
                        .header("X-Beat-Token", "in-token")
                        .header("Content-Type", "text/plain")
                        .POST(HttpRequest.BodyPublishers.ofString("plain line 1\nplain line 2\n"))
                        .build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                assertEquals(200, r1.statusCode());
                assertTrue(r1.body().contains("\"accepted\":2"), r1.body());

                String jsonArray = "[{\"message\":\"json one\",\"level\":\"warning\",\"traceId\":\"t1\","
                        + "\"orderId\":7,\"fields\":{\"k\":\"v\"}}]";
                HttpResponse<String> r2 = client.send(HttpRequest.newBuilder(uri)
                        .header("Authorization", "Bearer in-token")
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(jsonArray))
                        .build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                assertEquals(200, r2.statusCode());
                assertTrue(r2.body().contains("\"accepted\":1"), r2.body());

                HttpResponse<String> r3 = client.send(HttpRequest.newBuilder(uri)
                        .header("Authorization", "Bearer wrong")
                        .POST(HttpRequest.BodyPublishers.ofString("denied"))
                        .build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                assertEquals(401, r3.statusCode());

                HttpResponse<String> r4 = client.send(HttpRequest.newBuilder(uri).GET().build(),
                        HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                assertEquals(405, r4.statusCode());

                List<LogEvent> events = collector.awaitEvents(3, 5000);
                assertEquals(3, events.size());
                Map<String, LogEvent> byMsg = new LinkedHashMap<>();
                for (LogEvent e : events) {
                    byMsg.put(e.message(), e);
                }
                assertEquals("INFO", byMsg.get("plain line 1").level());
                assertEquals("http-test", byMsg.get("plain line 1").fields().get("source"));
                assertTrue(byMsg.get("plain line 1").fields().containsKey("http.remote"));
                LogEvent json = byMsg.get("json one");
                assertEquals("WARN", json.level());
                assertEquals("t1", json.traceId());
                assertEquals("7", json.fields().get("orderId"));
                assertEquals("v", json.fields().get("k"));
                assertEquals("http-test", json.fields().get("source"));
                assertTrue(agent.stats().readEvents() >= 3);
            } finally {
                agent.stop();
            }
        }
    }

    @Test
    void http输入未配置令牌时放行且支持事件包裹对象() throws Exception {
        int port = freePort();
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            Map<String, Object> root = TestConfigs.root("http-open", 14300);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            Map<String, Object> input = new LinkedHashMap<>();
            input.put("type", "http");
            input.put("id", "http-open");
            input.put("host", "127.0.0.1");
            input.put("port", port);
            @SuppressWarnings("unchecked")
            List<Object> inputs = (List<Object>) root.get("inputs");
            inputs.add(input);
            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                HttpClient client = HttpClient.newHttpClient();
                String body = "{\"events\":[{\"msg\":\"wrapped-a\"},{\"msg\":\"wrapped-b\",\"level\":\"ERR\"}]}";
                HttpResponse<String> resp = client.send(HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:" + port + "/"))
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                assertEquals(200, resp.statusCode());
                List<LogEvent> events = collector.awaitEvents(2, 5000);
                assertEquals(2, events.size());
                Map<String, String> levels = new LinkedHashMap<>();
                for (LogEvent e : events) {
                    levels.put(e.message(), e.level());
                }
                assertEquals("INFO", levels.get("wrapped-a"));
                assertEquals("ERROR", levels.get("wrapped-b"));
            } finally {
                agent.stop();
            }
        }
    }
}
