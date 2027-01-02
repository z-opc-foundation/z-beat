package com.zifang.z.beat;

import com.zifang.z.beat.status.StatsHistory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 3.2.0 前端观测能力：/ui 自包含观测台、/history 历史时间线、按输入统计与指标。 */
class DashboardTest {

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

    private static HttpResponse<String> get(int port, String path) throws Exception {
        return HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static String getOk(int port, String path) throws Exception {
        HttpResponse<String> resp = get(port, path);
        assertEquals(200, resp.statusCode(), path);
        return resp.body();
    }

    @Test
    void 观测台页面与历史时间线与按输入统计() throws Exception {
        Path log = dir.resolve("dash.log");
        Files.writeString(log, "hello line\ndropme line\n");
        Path out = dir.resolve("dash.ndjson");
        Map<String, Object> root = TestConfigs.root("dash", 14300);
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
        Map<String, Object> in = TestConfigs.addInput(root, "app", List.of(log.toString()));
        in.put("processors", List.of(Map.of("type", "drop_event",
                "when", Map.of("field", "message", "contains", "dropme"))));

        BeatAgent agent = new BeatAgent(TestConfigs.config(root));
        agent.start();
        try {
            int port = agent.statusPort();
            assertTrue(port > 0);
            await(() -> agent.stats().input("app").dropped() >= 1
                    && agent.stats().input("app").received() >= 2
                    && agent.stats().output("file-out").sentEvents() >= 1, 5000);

            // 1) /ui：自包含单页观测台（200 text/html，零外部资源引用）
            HttpResponse<String> ui = get(port, "/ui");
            assertEquals(200, ui.statusCode());
            String html = ui.body();
            String contentType = ui.headers().firstValue("content-type").orElse("");
            assertTrue(contentType.startsWith("text/html"), contentType);
            assertTrue(html.contains("z-beat 观测台"), "缺少标题");
            assertTrue(html.contains("id=\"rateChart\""), "缺少吞吐曲线画布");
            assertTrue(html.contains("id=\"outputsGrid\""), "缺少输出通道区域");
            assertTrue(html.contains("id=\"inputsBody\""), "缺少输入源区域");
            assertTrue(html.contains("id=\"reloadBtn\""), "缺少热重载入口");
            assertTrue(html.contains("/history") && html.contains("/stats"), "缺少数据端点引用");
            assertFalse(html.contains("http://") || html.contains("https://"),
                    "观测台页面不应引用任何外部资源");
            assertEquals(html, getOk(port, "/ui/"), "/ui/ 应与 /ui 等价");

            // 2) 根信息暴露观测台与历史端点
            String info = getOk(port, "/");
            assertTrue(info.contains("\"dashboardEndpoint\":\"/ui\""), info);
            assertTrue(info.contains("\"historyEndpoint\":\"/history\""), info);
            assertTrue(info.contains("\"version\":\"3.2.0\""), info);

            // 3) /stats：版本 + 按输入明细（含类型、目标、接收、丢弃、最近事件）
            String stats = getOk(port, "/stats");
            assertTrue(stats.contains("\"version\":\"3.2.0\""), stats);
            assertTrue(stats.contains("\"instanceId\":\"dash\""), stats);
            assertTrue(stats.contains("\"inputs\":{"), stats);
            assertTrue(stats.contains("\"id\":\"app\""), stats);
            assertTrue(stats.contains("\"type\":\"log\""), stats);
            assertTrue(stats.contains("\"received\":2"), stats);
            assertTrue(stats.contains("\"dropped\":1"), stats);
            assertTrue(stats.contains("\"lastEventAtMillis\":"), stats);

            // 4) /history：周期性采样出带时间线与分输出明细的点
            String history = getOk(port, "/history");
            assertTrue(history.contains("\"intervalMs\":2000"), history);
            assertTrue(history.contains("\"points\":["), history);
            assertTrue(history.contains("\"readEvents\""), history);
            assertTrue(history.contains("\"file-out\""), history);
            assertTrue(history.contains("\"sentEvents\""), history);

            // 5) Prometheus 按输入维度指标
            String metrics = getOk(port, "/metrics");
            assertTrue(metrics.contains("z_beat_input_events_received_total{input=\"app\"} 2"), metrics);
            assertTrue(metrics.contains("z_beat_input_events_dropped_total{input=\"app\"} 1"), metrics);

            // 6) favicon 直接 204，避免浏览器噪音日志
            assertEquals(204, get(port, "/favicon.ico").statusCode());
        } finally {
            agent.stop();
        }
    }

    @Test
    void 历史时间线环形有界且按输出记录() {
        BeatStats stats = new BeatStats();
        stats.registerInput("app", "log", "/var/log/app.log");
        stats.input("app").recordReceived();
        stats.addReadEvent();
        stats.output("o1").recordSent(3);
        stats.output("o1").recordSendFailure(new RuntimeException("boom"));

        StatsHistory history = new StatsHistory(stats, 2);
        history.record();
        stats.addReadEvent();
        history.record();
        stats.addReadEvent();
        history.record();

        assertEquals(2, history.size(), "环形容量应有界");
        List<Map<String, Object>> pts = history.points();
        assertEquals(2, pts.size());
        Map<String, Object> last = pts.get(pts.size() - 1);
        assertEquals(3L, ((Number) last.get("readEvents")).longValue());
        @SuppressWarnings("unchecked")
        Map<String, Object> outs = (Map<String, Object>) last.get("outputs");
        @SuppressWarnings("unchecked")
        Map<String, Object> o1 = (Map<String, Object>) outs.get("o1");
        assertEquals(3L, ((Number) o1.get("sentEvents")).longValue());
        assertEquals(1L, ((Number) o1.get("sendFailures")).longValue());

        // 输入计数与静态信息进入 /stats 快照
        Map<String, Object> snap = stats.snapshot();
        @SuppressWarnings("unchecked")
        Map<String, Object> inputs = (Map<String, Object>) snap.get("inputs");
        @SuppressWarnings("unchecked")
        Map<String, Object> app = (Map<String, Object>) inputs.get("app");
        assertEquals("log", app.get("type"));
        assertEquals("/var/log/app.log", app.get("target"));
        assertEquals(1L, ((Number) app.get("received")).longValue());
        assertEquals(0L, ((Number) app.get("dropped")).longValue());
    }
}
