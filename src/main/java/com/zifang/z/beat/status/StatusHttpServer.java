package com.zifang.z.beat.status;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.BeatMain;
import com.zifang.z.beat.BeatStats;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * 本地状态口（默认 127.0.0.1:5066）：
 * <ul>
 *   <li>GET / 基本信息</li>
 *   <li>GET /stats JSON 计数（含分输出明细）</li>
 *   <li>GET /health 存活与输出健康（up / degraded）</li>
 *   <li>GET /metrics Prometheus 文本格式指标</li>
 *   <li>GET /config 脱敏后的生效配置摘要</li>
 *   <li>GET /ui 自包含前端观测台（实时仪表盘，无外部资源依赖）</li>
 *   <li>GET /history 吞吐/积压历史时间线（供观测台绘图）</li>
 *   <li>POST /reload 触发本地配置热重载</li>
 * </ul>
 * 只绑本机回环，默认不对外暴露。
 */
public final class StatusHttpServer {

    private final String host;
    private final int port;
    private final String instanceId;
    private final BeatStats stats;
    private final Supplier<Map<String, Object>> reloadHandler;
    private final Supplier<Map<String, Object>> configHandler;
    private final Supplier<List<Map<String, Object>>> historyHandler;
    private static final String DASHBOARD_HTML = loadDashboard();
    private HttpServer server;
    private ExecutorService executor;

    public StatusHttpServer(String host, int port, String instanceId, BeatStats stats) {
        this(host, port, instanceId, stats, null, null, null);
    }

    public StatusHttpServer(String host, int port, String instanceId, BeatStats stats,
                            Supplier<Map<String, Object>> reloadHandler) {
        this(host, port, instanceId, stats, reloadHandler, null, null);
    }

    public StatusHttpServer(String host, int port, String instanceId, BeatStats stats,
                            Supplier<Map<String, Object>> reloadHandler,
                            Supplier<Map<String, Object>> configHandler) {
        this(host, port, instanceId, stats, reloadHandler, configHandler, null);
    }

    public StatusHttpServer(String host, int port, String instanceId, BeatStats stats,
                            Supplier<Map<String, Object>> reloadHandler,
                            Supplier<Map<String, Object>> configHandler,
                            Supplier<List<Map<String, Object>>> historyHandler) {
        this.host = host == null || host.trim().isEmpty() ? "127.0.0.1" : host.trim();
        this.port = port;
        this.instanceId = instanceId;
        this.stats = stats;
        this.reloadHandler = reloadHandler;
        this.configHandler = configHandler;
        this.historyHandler = historyHandler;
    }

    private static String loadDashboard() {
        try (InputStream in = StatusHttpServer.class.getResourceAsStream("dashboard.html")) {
            if (in == null) {
                return "<!doctype html><meta charset=\"utf-8\"><h1>z-beat dashboard</h1>"
                        + "<p>dashboard.html 资源缺失</p>";
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            return "<!doctype html><meta charset=\"utf-8\"><h1>z-beat dashboard</h1>"
                    + "<p>dashboard 读取失败: " + e.getMessage() + "</p>";
        }
    }

    public void start() throws IOException {
        if (server != null) {
            return;
        }
        HttpServer s = HttpServer.create(new InetSocketAddress(host, port), 0);
        AtomicInteger seq = new AtomicInteger();
        executor = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "z-beat-http-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        s.setExecutor(executor);
        s.createContext("/", this::handle);
        s.start();
        this.server = s;
    }

    public int port() {
        return server == null ? -1 : server.getAddress().getPort();
    }

    public void stop() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod();
            if ("POST".equalsIgnoreCase(method) && "/reload".equals(path)) {
                if (reloadHandler == null) {
                    respond(exchange, 404, mapOf("error", "not found"));
                    return;
                }
                Map<String, Object> result = reloadHandler.get();
                Object ok = result == null ? null : result.get("ok");
                int status = Boolean.TRUE.equals(ok) ? 200 : 400;
                if (result == null) {
                    result = mapOf("ok", false);
                    result.put("error", "reload handler returned null");
                }
                respond(exchange, status, result);
                return;
            }
            if (!"GET".equalsIgnoreCase(method)) {
                respond(exchange, 405, mapOf("error", "方法不支持"));
                return;
            }
            if ("/".equals(path)) {
                Map<String, Object> info = new LinkedHashMap<>();
                info.put("name", "z-beat");
                info.put("version", BeatMain.VERSION);
                info.put("instanceId", instanceId);
                info.put("statsEndpoint", "/stats");
                info.put("healthEndpoint", "/health");
                info.put("metricsEndpoint", "/metrics");
                info.put("configEndpoint", "/config");
                info.put("dashboardEndpoint", "/ui");
                info.put("historyEndpoint", "/history");
                if (reloadHandler != null) {
                    info.put("reloadEndpoint", "POST /reload");
                }
                respond(exchange, 200, info);
            } else if ("/ui".equals(path) || "/ui/".equals(path)) {
                respondHtml(exchange, 200, DASHBOARD_HTML);
            } else if ("/favicon.ico".equals(path)) {
                exchange.sendResponseHeaders(204, -1);
            } else if ("/history".equals(path)) {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("intervalMs", 2000);
                body.put("points", historyHandler == null ? List.of() : historyHandler.get());
                respond(exchange, 200, body);
            } else if ("/stats".equals(path)) {
                Map<String, Object> snapshot = stats.snapshot();
                snapshot.put("version", BeatMain.VERSION);
                snapshot.put("instanceId", instanceId);
                respond(exchange, 200, snapshot);
            } else if ("/health".equals(path) || "/healthz".equals(path)) {
                boolean healthy = stats.healthy();
                Map<String, Object> health = new LinkedHashMap<>();
                health.put("status", healthy ? "up" : "degraded");
                health.put("instanceId", instanceId);
                health.put("healthy", healthy);
                health.put("uptimeMillis", System.currentTimeMillis() - stats.startTimeMillis());
                Map<String, Object> outs = new LinkedHashMap<>();
                for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
                    BeatStats.OutputCounters c = e.getValue();
                    Map<String, Object> o = new LinkedHashMap<>();
                    o.put("healthy", c.consecutiveFailures() == 0);
                    o.put("consecutiveFailures", c.consecutiveFailures());
                    o.put("spoolPending", c.spoolPending());
                    o.put("lastError", c.lastError());
                    outs.put(e.getKey(), o);
                }
                health.put("outputs", outs);
                respond(exchange, 200, health);
            } else if ("/metrics".equals(path)) {
                respondText(exchange, 200, prometheus());
            } else if ("/config".equals(path)) {
                if (configHandler == null) {
                    respond(exchange, 404, mapOf("error", "not found"));
                } else {
                    respond(exchange, 200, configHandler.get());
                }
            } else {
                respond(exchange, 404, mapOf("error", "not found"));
            }
        } catch (RuntimeException e) {
            respond(exchange, 500, mapOf("error", "内部错误: " + e.getMessage()));
        } finally {
            exchange.close();
        }
    }

    /** Prometheus 文本曝光格式（0.0.4）：全局计数 + 按输出维度的计数/水位/水位时间。 */
    String prometheus() {
        StringBuilder sb = new StringBuilder(2048);
        long now = System.currentTimeMillis();
        double uptime = (now - stats.startTimeMillis()) / 1000.0;

        sb.append("# HELP z_beat_uptime_seconds 进程运行时长（秒）\n");
        sb.append("# TYPE z_beat_uptime_seconds gauge\n");
        sb.append("z_beat_uptime_seconds ").append(num(uptime)).append('\n');

        sb.append("# HELP z_beat_events_read_total 已读取事件总数\n");
        sb.append("# TYPE z_beat_events_read_total counter\n");
        sb.append("z_beat_events_read_total ").append(stats.readEvents()).append('\n');

        sb.append("# HELP z_beat_active_files 当前跟踪的活跃文件数\n");
        sb.append("# TYPE z_beat_active_files gauge\n");
        sb.append("z_beat_active_files ").append(stats.activeFiles()).append('\n');

        sb.append("# HELP z_beat_json_parse_failures_total JSON 解析失败总数\n");
        sb.append("# TYPE z_beat_json_parse_failures_total counter\n");
        sb.append("z_beat_json_parse_failures_total ").append(stats.jsonParseFailures()).append('\n');

        sb.append("# HELP z_beat_processor_dropped_total 被处理器丢弃的事件总数\n");
        sb.append("# TYPE z_beat_processor_dropped_total counter\n");
        sb.append("z_beat_processor_dropped_total ").append(stats.processorDropped()).append('\n');

        sb.append("# HELP z_beat_processor_errors_total 处理器运行异常总数\n");
        sb.append("# TYPE z_beat_processor_errors_total counter\n");
        sb.append("z_beat_processor_errors_total ").append(stats.processorErrors()).append('\n');

        sb.append("# HELP z_beat_input_events_received_total 各输入接收的事件数\n");
        sb.append("# TYPE z_beat_input_events_received_total counter\n");
        for (Map.Entry<String, BeatStats.InputCounters> e : stats.inputs().entrySet()) {
            sb.append("z_beat_input_events_received_total{input=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().received()).append('\n');
        }

        sb.append("# HELP z_beat_input_events_dropped_total 各输入被处理器丢弃的事件数\n");
        sb.append("# TYPE z_beat_input_events_dropped_total counter\n");
        for (Map.Entry<String, BeatStats.InputCounters> e : stats.inputs().entrySet()) {
            sb.append("z_beat_input_events_dropped_total{input=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().dropped()).append('\n');
        }

        sb.append("# HELP z_beat_output_events_sent_total 各输出成功投递的事件数\n");
        sb.append("# TYPE z_beat_output_events_sent_total counter\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_events_sent_total{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().sentEvents()).append('\n');
        }

        sb.append("# HELP z_beat_output_batches_sent_total 各输出成功投递的批次数\n");
        sb.append("# TYPE z_beat_output_batches_sent_total counter\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_batches_sent_total{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().sentBatches()).append('\n');
        }

        sb.append("# HELP z_beat_output_send_failures_total 各输出发送失败次数\n");
        sb.append("# TYPE z_beat_output_send_failures_total counter\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_send_failures_total{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().sendFailures()).append('\n');
        }

        sb.append("# HELP z_beat_output_dropped_events_total 各输出丢弃的事件数\n");
        sb.append("# TYPE z_beat_output_dropped_events_total counter\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_dropped_events_total{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().droppedEvents()).append('\n');
        }

        sb.append("# HELP z_beat_output_filtered_events_total 各输出因路由规则未投递的事件数\n");
        sb.append("# TYPE z_beat_output_filtered_events_total counter\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_filtered_events_total{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().filteredEvents()).append('\n');
        }

        sb.append("# HELP z_beat_output_queue_depth 各输出内存队列当前深度\n");
        sb.append("# TYPE z_beat_output_queue_depth gauge\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_queue_depth{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().queueDepth()).append('\n');
        }

        sb.append("# HELP z_beat_output_spool_pending_batches 各输出盘存待回放批次数\n");
        sb.append("# TYPE z_beat_output_spool_pending_batches gauge\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_spool_pending_batches{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().spoolPending()).append('\n');
        }

        sb.append("# HELP z_beat_output_spool_pending_bytes 各输出盘存待回放字节数\n");
        sb.append("# TYPE z_beat_output_spool_pending_bytes gauge\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_spool_pending_bytes{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().spoolPendingBytes()).append('\n');
        }

        sb.append("# HELP z_beat_output_last_send_timestamp_seconds 各输出最近一次成功发送的 Unix 时间（秒）\n");
        sb.append("# TYPE z_beat_output_last_send_timestamp_seconds gauge\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            Map<String, Object> snap = e.getValue().snapshot();
            Object last = snap.get("lastSendAtMillis");
            double sec = last instanceof Number ? ((Number) last).longValue() / 1000.0 : 0.0;
            sb.append("z_beat_output_last_send_timestamp_seconds{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(num(sec)).append('\n');
        }

        sb.append("# HELP z_beat_output_healthy 各输出是否无连续失败（1=健康）\n");
        sb.append("# TYPE z_beat_output_healthy gauge\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            sb.append("z_beat_output_healthy{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(e.getValue().consecutiveFailures() == 0 ? 1 : 0).append('\n');
        }

        sb.append("# HELP z_beat_output_heartbeat_failures_total 各输出心跳失败次数\n");
        sb.append("# TYPE z_beat_output_heartbeat_failures_total counter\n");
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            Map<String, Object> snap = e.getValue().snapshot();
            sb.append("z_beat_output_heartbeat_failures_total{output=\"").append(label(e.getKey())).append("\"} ")
                    .append(snap.get("heartbeatFailures")).append('\n');
        }
        return sb.toString();
    }

    private static String num(double v) {
        return String.format(Locale.ROOT, "%.3f", v);
    }

    private static String label(String v) {
        return v == null ? "" : v.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n");
    }

    private static Map<String, Object> mapOf(String key, Object value) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(key, value);
        return m;
    }

    private static void respond(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = JsonUtil.toJson(body).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void respondHtml(HttpExchange exchange, int status, String html) throws IOException {
        byte[] bytes = html.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-cache");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void respondText(HttpExchange exchange, int status, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }
}
