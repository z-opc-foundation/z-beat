package com.zifang.z.beat;

import com.zifang.z.observer.core.model.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** HTTP 输入 TLS：服务端证书加密接收，加载期强制 keystore 校验。 */
class HttpInputTlsTest {

    private static final String PASS = "changeit";
    @TempDir
    static Path certDir;
    private static Path serverStore;

    @BeforeAll
    static void generateCert() throws Exception {
        serverStore = certDir.resolve("http-server.p12");
        keytool("-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048",
                "-validity", "2", "-dname", "CN=localhost", "-ext", "SAN=dns:localhost,ip:127.0.0.1",
                "-storetype", "PKCS12", "-keystore", serverStore.toString(),
                "-storepass", PASS, "-keypass", PASS);
    }

    private static void keytool(String... args) throws Exception {
        Path keytool = Paths.get(System.getProperty("java.home"), "bin", "keytool");
        if (!Files.isExecutable(keytool)) {
            keytool = Paths.get("keytool");
        }
        List<String> cmd = new ArrayList<>();
        cmd.add(keytool.toString());
        for (String a : args) {
            cmd.add(a);
        }
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (InputStream in = p.getInputStream()) {
            byte[] buf = new byte[1024];
            int n;
            while ((n = in.read(buf)) >= 0) {
                out.write(buf, 0, n);
            }
        }
        if (p.waitFor() != 0) {
            throw new IllegalStateException("keytool 失败: " + out);
        }
    }

    @AfterEach
    void clearProps() {
        System.clearProperty("Z_BEAT_TLS_KEYSTORE_PASSWORD");
        System.clearProperty("Z_BEAT_TLS_TRUSTSTORE_PASSWORD");
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static SSLContext trustAllContext() throws Exception {
        TrustManager[] trustAll = new TrustManager[]{new X509TrustManager() {
            @Override
            public void checkClientTrusted(X509Certificate[] chain, String authType) {
            }

            @Override
            public void checkServerTrusted(X509Certificate[] chain, String authType) {
            }

            @Override
            public X509Certificate[] getAcceptedIssuers() {
                return new X509Certificate[0];
            }
        }};
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, trustAll, null);
        return ctx;
    }

    @Test
    void https输入接收加密推送() throws Exception {
        System.setProperty("Z_BEAT_TLS_KEYSTORE_PASSWORD", PASS);
        int port = freePort();
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            Map<String, Object> root = TestConfigs.root("http-tls-in", 14300);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            Map<String, Object> input = new LinkedHashMap<>();
            input.put("type", "http");
            input.put("id", "https-in");
            input.put("host", "127.0.0.1");
            input.put("port", port);
            input.put("path", "/logs");
            Map<String, Object> tls = new LinkedHashMap<>();
            tls.put("enabled", true);
            tls.put("keystore", serverStore.toString());
            tls.put("keystoreType", "PKCS12");
            tls.put("keystorePasswordEnv", "Z_BEAT_TLS_KEYSTORE_PASSWORD");
            tls.put("clientAuth", "none");
            input.put("tls", tls);
            @SuppressWarnings("unchecked")
            List<Object> inputs = (List<Object>) root.get("inputs");
            inputs.add(input);

            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                HttpClient client = HttpClient.newBuilder()
                        .sslContext(trustAllContext())
                        .connectTimeout(Duration.ofSeconds(2))
                        .build();
                URI uri = URI.create("https://127.0.0.1:" + port + "/logs");
                HttpResponse<String> resp = client.send(HttpRequest.newBuilder(uri)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"message\":\"secret over tls\",\"level\":\"warn\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                assertEquals(200, resp.statusCode(), resp.body());
                assertTrue(resp.body().contains("\"accepted\":1"), resp.body());
                List<LogEvent> events = collector.awaitEvents(1, 5000);
                assertEquals(1, events.size());
                assertEquals("secret over tls", events.get(0).message());
                assertEquals("WARN", events.get(0).level());
            } finally {
                agent.stop();
            }
        }
    }

    @Test
    void http输入启用tls但缺keystore在加载期报错() {
        Map<String, Object> root = TestConfigs.root("http-tls-bad", 14300);
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("type", "http");
        input.put("id", "bad-http");
        input.put("host", "127.0.0.1");
        input.put("port", 18081);
        input.put("tls", Map.of("enabled", true));
        @SuppressWarnings("unchecked")
        List<Object> inputs = (List<Object>) root.get("inputs");
        inputs.add(input);
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(root));
    }
}
