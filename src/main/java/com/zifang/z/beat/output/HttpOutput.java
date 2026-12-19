package com.zifang.z.beat.output;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.observer.core.model.LogBatch;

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

/** HTTP 输出：把 LogBatch JSON POST 到配置的接收地址（Bearer/静态头可配，密钥只从环境变量/文件读）。 */
public final class HttpOutput implements OutputClient {

    private final String name;
    private final URI uri;
    private final String token;
    private final String authHeader;
    private final Map<String, String> headers;
    private final Duration timeout;
    private final HttpClient client;

    public HttpOutput(String url, String token, String authHeader, Map<String, String> headers,
                      int timeoutMs) {
        this(url, token, authHeader, headers, timeoutMs, null);
    }

    public HttpOutput(String url, String token, String authHeader, Map<String, String> headers,
                      int timeoutMs, SSLContext sslContext) {
        this.name = "http:" + url;
        this.uri = URI.create(url);
        this.token = token;
        this.authHeader = authHeader == null || authHeader.isBlank() ? "Authorization" : authHeader;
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
        byte[] body = JsonUtil.toJson(batch).getBytes(StandardCharsets.UTF_8);
        HttpRequest.Builder req = HttpRequest.newBuilder(uri)
                .timeout(timeout)
                .header("Content-Type", "application/json; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        for (Map.Entry<String, String> e : headers.entrySet()) {
            req.header(e.getKey(), e.getValue());
        }
        if (token != null && !token.isEmpty()) {
            req.header(authHeader, "Bearer " + token);
        }
        HttpResponse<String> resp;
        try {
            resp = client.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("HTTP 输出被中断", e);
        }
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IOException("HTTP 输出返回 " + resp.statusCode() + ": " + resp.body());
        }
    }

    @Override
    public void sendHeartbeat(String instanceId) {
        // HTTP 接收端以每次日志投递的可用性为准，无需独立心跳帧。
    }

    @Override
    public void close() {
        // JDK HttpClient 无需显式关闭（Java 17）。
    }
}
