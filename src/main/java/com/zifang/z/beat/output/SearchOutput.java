package com.zifang.z.beat.output;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.observer.core.model.LogBatch;
import com.zifang.z.observer.core.model.LogEvent;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import javax.net.ssl.SSLContext;

/**
 * z-search / Elasticsearch 兼容的 {@code _bulk} 输出：每个事件一条 index 操作，NDJSON 批量写入。
 *
 * <p>请求地址取 {@code url}（基准地址自动拼 {@code /_bulk}，已带 {@code /_bulk} 原样用）；
 * 认证默认 {@code Authorization: ApiKey <token>}（令牌来自 {@code Z_SEARCH_API_KEY} 或指定环境变量/文件）。</p>
 */
public final class SearchOutput implements OutputClient {

    private final String name;
    private final URI bulkUri;
    private final String index;
    private final String token;
    private final String authHeader;
    private final String authScheme;
    private final String compression;
    private final Map<String, String> headers;
    private final Duration timeout;
    private final HttpClient client;

    public SearchOutput(String url, String index, String token, String authHeader, String authScheme,
                        Map<String, String> headers, int timeoutMs, SSLContext sslContext,
                        String compression) {
        String base = url.trim();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        this.bulkUri = URI.create(base.endsWith("/_bulk") ? base : base + "/_bulk");
        this.name = "search:" + bulkUri;
        this.index = index;
        this.token = token;
        this.authHeader = authHeader == null || authHeader.isBlank() ? "Authorization" : authHeader;
        this.authScheme = authScheme == null ? "" : authScheme.trim();
        this.compression = "gzip".equals(compression) ? "gzip" : "none";
        this.headers = headers == null ? Collections.emptyMap() : headers;
        this.timeout = Duration.ofMillis(Math.max(1000, timeoutMs));
        HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(timeout);
        if (sslContext != null) {
            builder.sslContext(sslContext);
        }
        this.client = builder.build();
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public void sendLogs(LogBatch batch) throws IOException {
        StringBuilder ndjson = new StringBuilder(batch.events().size() * 256 + 128);
        String action = "{\"index\":{\"_index\":\"" + escapeJson(index) + "\"}}\n";
        for (LogEvent event : batch.events()) {
            ndjson.append(action);
            ndjson.append(JsonUtil.toJson(EventDocuments.toMap(event))).append('\n');
        }
        byte[] raw = ndjson.toString().getBytes(StandardCharsets.UTF_8);
        byte[] body = raw;
        boolean gzip = "gzip".equals(compression);
        if (gzip) {
            body = GzipSupport.gzip(raw);
        }
        HttpRequest.Builder req = HttpRequest.newBuilder(bulkUri)
                .timeout(timeout)
                .header("Content-Type", "application/x-ndjson; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        if (gzip) {
            req.header("Content-Encoding", "gzip");
        }
        for (Map.Entry<String, String> e : headers.entrySet()) {
            req.header(e.getKey(), e.getValue());
        }
        if (token != null && !token.isEmpty()) {
            String value = authScheme.isEmpty() ? token : authScheme + " " + token;
            req.header(authHeader, value);
        }
        HttpResponse<String> resp;
        try {
            resp = client.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("search 输出被中断", e);
        }
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IOException("search 输出返回 " + resp.statusCode() + ": " + resp.body());
        }
    }

    private static String escapeJson(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '"' || c == '\\') {
                sb.append('\\');
            }
            sb.append(c);
        }
        return sb.toString();
    }

    @Override
    public void sendHeartbeat(String instanceId) {
        // 检索写入端以每次 bulk 请求的可用性为准，无需独立心跳帧。
    }

    @Override
    public void close() {
        // JDK HttpClient 无需显式关闭（Java 17）。
    }
}
