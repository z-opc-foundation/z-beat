package com.zifang.z.beat.input;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import com.zifang.z.beat.output.TlsSupport;
import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.pipeline.QueuedEvent;
import com.zifang.z.beat.processor.LevelProcessor;
import com.zifang.z.observer.core.model.LogEvent;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

/**
 * HTTP 输入：内置轻量接收端（POST），让应用/脚本/边缘网关直接推送日志。
 *
 * <p>请求体支持三种形态：纯文本/NDJSON（每行一条日志）、JSON 对象（单条事件或 {@code {"events":[...]}}）、
 * JSON 数组（多条事件）；JSON 事件里 {@code fields} 子对象会合并进字段。
 * 配置了 {@code authTokenEnv/authTokenFile} 时校验 {@code Authorization: Bearer <token>} 或 {@code X-Beat-Token}。</p>
 */
public final class HttpInput implements LogSource {

    private final BeatConfig.LogInput config;
    private final BeatStats stats;
    private final FileLogInput.Sink sink;
    private final String token;
    private HttpServer server;
    private ExecutorService executor;

    public HttpInput(BeatConfig.LogInput config, BeatStats stats, FileLogInput.Sink sink) {
        this.config = config;
        this.stats = stats;
        this.sink = sink;
        this.token = config.resolveAuthToken();
    }

    @Override
    public String id() {
        return config.id;
    }

    @Override
    public void start() {
        if (server != null) {
            return;
        }
        try {
            HttpServer s;
            if (config.tls != null && config.tls.enabled) {
                SSLContext ctx = TlsSupport.createServer(config.tls);
                HttpsServer https = HttpsServer.create(new InetSocketAddress(config.host, config.port), 64);
                https.setHttpsConfigurator(new HttpsConfigurator(ctx) {
                    @Override
                    public void configure(HttpsParameters params) {
                        SSLParameters sslParams = getSSLContext().getDefaultSSLParameters();
                        if ("require".equals(config.tls.clientAuth)) {
                            sslParams.setNeedClientAuth(true);
                        } else if ("optional".equals(config.tls.clientAuth)) {
                            sslParams.setWantClientAuth(true);
                        }
                        params.setSSLParameters(sslParams);
                    }
                });
                s = https;
            } else {
                s = HttpServer.create(new InetSocketAddress(config.host, config.port), 64);
            }
            AtomicInteger seq = new AtomicInteger();
            this.executor = Executors.newFixedThreadPool(4, r -> {
                Thread t = new Thread(r, "z-beat-http-" + config.id + "-" + seq.incrementAndGet());
                t.setDaemon(true);
                return t;
            });
            s.setExecutor(this.executor);
            s.createContext(config.httpPath, this::handle);
            s.start();
            this.server = s;
        } catch (IOException e) {
            throw new IllegalStateException("http 输入监听失败 " + config.host + ":" + config.port
                    + " path=" + config.httpPath + ": " + e.getMessage(), e);
        }
    }

    @Override
    public void stop() {
        HttpServer s = server;
        server = null;
        if (s != null) {
            s.stop(0);
        }
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    private void handle(HttpExchange exchange) {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                respond(exchange, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            if (!authorized(exchange)) {
                respond(exchange, 401, "{\"error\":\"unauthorized\"}");
                return;
            }
            byte[] body = readLimited(exchange.getRequestBody());
            if (body == null) {
                respond(exchange, 413, "{\"error\":\"request body too large\"}");
                return;
            }
            String remote = exchange.getRemoteAddress() == null ? ""
                    : exchange.getRemoteAddress().getAddress().getHostAddress();
            List<LogEvent> events;
            try {
                events = parseBody(new String(body, StandardCharsets.UTF_8), remote);
            } catch (IllegalArgumentException e) {
                respond(exchange, 400, "{\"error\":\"" + escape(String.valueOf(e.getMessage())) + "\"}");
                return;
            }
            int accepted = 0;
            for (LogEvent event : events) {
                try {
                    sink.accept(new QueuedEvent(event, null));
                    stats.addReadEvent();
                    accepted++;
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            respond(exchange, 200, "{\"accepted\":" + accepted + "}");
        } catch (IOException e) {
            try {
                respond(exchange, 500, "{\"error\":\"internal error\"}");
            } catch (IOException ignored) {
                // ignore
            }
        } finally {
            exchange.close();
        }
    }

    private boolean authorized(HttpExchange exchange) {
        if (token == null || token.isEmpty()) {
            return true;
        }
        String auth = exchange.getRequestHeaders().getFirst("Authorization");
        if (auth != null && auth.equals("Bearer " + token)) {
            return true;
        }
        String direct = exchange.getRequestHeaders().getFirst("X-Beat-Token");
        return direct != null && direct.equals(token);
    }

    private byte[] readLimited(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int n;
        while ((n = in.read(buf)) != -1) {
            if (out.size() + n > config.maxBodyBytes) {
                return null;
            }
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    private void respond(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private List<LogEvent> parseBody(String body, String remote) {
        List<LogEvent> out = new ArrayList<>();
        if (body == null) {
            return out;
        }
        String trimmed = body.trim();
        if (trimmed.isEmpty()) {
            return out;
        }
        if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
            try {
                Object plain = JsonUtil.toPlainValue(JsonUtil.parse(trimmed));
                if (plain instanceof Map) {
                    Map<?, ?> m = (Map<?, ?>) plain;
                    Object events = m.get("events");
                    if (events instanceof List) {
                        for (Object item : (List<?>) events) {
                            out.add(eventFromItem(item, remote));
                        }
                    } else {
                        out.add(eventFromMap(m, remote));
                    }
                    return out;
                }
                if (plain instanceof List) {
                    for (Object item : (List<?>) plain) {
                        out.add(eventFromItem(item, remote));
                    }
                    return out;
                }
            } catch (RuntimeException ignored) {
                // 不是合法 JSON：按行文本处理
                out.clear();
            }
        }
        for (String line : body.split("\\r?\\n")) {
            if (line.trim().isEmpty()) {
                continue;
            }
            String lt = line.trim();
            if (lt.startsWith("{")) {
                try {
                    Object plain = JsonUtil.toPlainValue(JsonUtil.parse(lt));
                    if (plain instanceof Map) {
                        out.add(eventFromMap((Map<?, ?>) plain, remote));
                        continue;
                    }
                } catch (RuntimeException ignored) {
                    // 退回文本行
                }
            }
            out.add(textEvent(line, remote));
        }
        return out;
    }

    private LogEvent eventFromItem(Object item, String remote) {
        if (item instanceof Map) {
            return eventFromMap((Map<?, ?>) item, remote);
        }
        return textEvent(item == null ? "" : String.valueOf(item), remote);
    }

    private LogEvent textEvent(String line, String remote) {
        Map<String, String> extra = new LinkedHashMap<>();
        if (!remote.isEmpty()) {
            extra.put("http.remote", remote);
        }
        return EventParser.build(config.id, line, config.fields, config.json, extra, stats, "INFO", "z-beat");
    }

    private static final Set<String> RESERVED = Set.of(
            "message", "msg", "level", "logger", "thread", "timestamp", "@timestamp", "time",
            "timestampMillis", "traceId", "spanId", "fields");

    private LogEvent eventFromMap(Map<?, ?> m, String remote) {
        String message = null;
        Object msgVal = m.containsKey("message") ? m.get("message") : m.get("msg");
        if (msgVal != null) {
            message = String.valueOf(msgVal);
        }
        String level = "INFO";
        Object lvlVal = m.get("level");
        if (lvlVal != null) {
            String norm = LevelProcessor.normalize(String.valueOf(lvlVal));
            if (norm != null) {
                level = norm;
            }
        }
        long timestamp = System.currentTimeMillis();
        for (String k : new String[]{"timestamp", "@timestamp", "time", "timestampMillis"}) {
            if (m.containsKey(k)) {
                Long ts = EventParser.parseTimestamp(m.get(k));
                if (ts != null) {
                    timestamp = ts;
                    break;
                }
            }
        }
        String logger = m.get("logger") == null ? config.id : String.valueOf(m.get("logger"));
        String thread = m.get("thread") == null ? "http" : String.valueOf(m.get("thread"));
        String traceId = m.get("traceId") == null ? null : String.valueOf(m.get("traceId"));
        String spanId = m.get("spanId") == null ? null : String.valueOf(m.get("spanId"));

        Map<String, String> fields = new LinkedHashMap<>(config.fields);
        if (!remote.isEmpty()) {
            fields.put("http.remote", remote);
        }
        Object nested = m.get("fields");
        if (nested instanceof Map) {
            for (Map.Entry<?, ?> e : ((Map<?, ?>) nested).entrySet()) {
                if (e.getKey() != null && e.getValue() != null) {
                    fields.put(String.valueOf(e.getKey()), stringify(e.getValue()));
                }
            }
        }
        for (Map.Entry<?, ?> e : m.entrySet()) {
            if (e.getKey() == null || e.getValue() == null) continue;
            String k = String.valueOf(e.getKey());
            if (RESERVED.contains(k)) continue;
            fields.put(k, stringify(e.getValue()));
        }
        return LogEvent.builder()
                .timestampMillis(timestamp)
                .level(level)
                .logger(logger)
                .thread(thread)
                .message(message == null ? "" : message)
                .traceId(traceId)
                .spanId(spanId)
                .fields(fields)
                .build();
    }

    private static String stringify(Object v) {
        if (v instanceof Map || v instanceof List) {
            return JsonUtil.toJson(v);
        }
        return String.valueOf(v);
    }

    private static String escape(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", " ").replace("\r", " ");
    }
}
