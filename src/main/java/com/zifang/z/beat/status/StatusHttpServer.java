package com.zifang.z.beat.status;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.BeatStats;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 本地状态口（默认 127.0.0.1:5066）：GET / 信息、GET /stats 计数、GET /health 存活。
 * 只绑本机回环，默认不对外暴露。
 */
public final class StatusHttpServer {

    private final String host;
    private final int port;
    private final String instanceId;
    private final BeatStats stats;
    private final Supplier<Map<String, Object>> reloadHandler;
    private HttpServer server;
    private ExecutorService executor;

    public StatusHttpServer(String host, int port, String instanceId, BeatStats stats) {
        this(host, port, instanceId, stats, null);
    }

    public StatusHttpServer(String host, int port, String instanceId, BeatStats stats,
                            Supplier<Map<String, Object>> reloadHandler) {
        this.host = host == null || host.trim().isEmpty() ? "127.0.0.1" : host.trim();
        this.port = port;
        this.instanceId = instanceId;
        this.stats = stats;
        this.reloadHandler = reloadHandler;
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
                info.put("version", "2.0.0");
                info.put("instanceId", instanceId);
                info.put("statsEndpoint", "/stats");
                info.put("healthEndpoint", "/health");
                if (reloadHandler != null) {
                    info.put("reloadEndpoint", "POST /reload");
                }
                respond(exchange, 200, info);
            } else if ("/stats".equals(path)) {
                respond(exchange, 200, stats.snapshot());
            } else if ("/health".equals(path) || "/healthz".equals(path)) {
                Map<String, Object> health = new LinkedHashMap<>();
                health.put("status", "up");
                health.put("instanceId", instanceId);
                health.put("uptimeMillis", System.currentTimeMillis() - stats.startTimeMillis());
                respond(exchange, 200, health);
            } else {
                respond(exchange, 404, mapOf("error", "not found"));
            }
        } catch (RuntimeException e) {
            respond(exchange, 500, mapOf("error", "内部错误: " + e.getMessage()));
        } finally {
            exchange.close();
        }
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
}
