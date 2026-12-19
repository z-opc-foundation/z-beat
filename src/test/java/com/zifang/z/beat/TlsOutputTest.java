package com.zifang.z.beat;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.output.CollectorClient;
import com.zifang.z.beat.output.HttpOutput;
import com.zifang.z.beat.output.TlsSupport;
import com.zifang.z.observer.core.model.LogBatch;
import com.zifang.z.observer.core.model.LogEvent;
import com.zifang.z.observer.core.protocol.FrameType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 输出侧 TLS / mTLS：observer 帧协议与 HTTP 输出两条链路。 */
class TlsOutputTest {

    private static final String PASS = "changeit";

    @TempDir
    static Path dir;

    private static Path serverStore;
    private static Path clientStore;
    private static Path serverTrust;
    private static Path clientTrust;

    @BeforeAll
    static void generateCerts() throws Exception {
        serverStore = dir.resolve("server.p12");
        clientStore = dir.resolve("client.p12");
        serverTrust = dir.resolve("server-trust.p12");
        clientTrust = dir.resolve("client-trust.p12");
        Path serverCert = dir.resolve("server.cer");
        Path clientCert = dir.resolve("client.cer");
        keytool("-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048",
                "-validity", "2", "-dname", "CN=localhost", "-ext", "SAN=dns:localhost,ip:127.0.0.1",
                "-storetype", "PKCS12", "-keystore", serverStore.toString(),
                "-storepass", PASS, "-keypass", PASS);
        keytool("-genkeypair", "-alias", "client", "-keyalg", "RSA", "-keysize", "2048",
                "-validity", "2", "-dname", "CN=z-beat",
                "-storetype", "PKCS12", "-keystore", clientStore.toString(),
                "-storepass", PASS, "-keypass", PASS);
        keytool("-exportcert", "-rfc", "-alias", "server", "-keystore", serverStore.toString(),
                "-storepass", PASS, "-file", serverCert.toString());
        keytool("-exportcert", "-rfc", "-alias", "client", "-keystore", clientStore.toString(),
                "-storepass", PASS, "-file", clientCert.toString());
        keytool("-importcert", "-noprompt", "-alias", "server", "-file", serverCert.toString(),
                "-storetype", "PKCS12", "-keystore", clientTrust.toString(), "-storepass", PASS);
        keytool("-importcert", "-noprompt", "-alias", "client", "-file", clientCert.toString(),
                "-storetype", "PKCS12", "-keystore", serverTrust.toString(), "-storepass", PASS);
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

    private static SSLContext sslContext(Path keystore, Path truststore) throws Exception {
        KeyManagerFactory kmf = null;
        if (keystore != null) {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(keystore)) {
                ks.load(in, PASS.toCharArray());
            }
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, PASS.toCharArray());
        }
        TrustManagerFactory tmf = null;
        if (truststore != null) {
            KeyStore ts = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(truststore)) {
                ts.load(in, PASS.toCharArray());
            }
            tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ts);
        }
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf == null ? null : kmf.getKeyManagers(),
                tmf == null ? null : tmf.getTrustManagers(), null);
        return ctx;
    }

    private static BeatConfig.Tls tls(boolean withClientCert) {
        Map<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("enabled", true);
        m.put("truststore", clientTrust.toString());
        if (withClientCert) {
            m.put("keystore", clientStore.toString());
        }
        Map<String, Object> out = new java.util.LinkedHashMap<>();
        out.put("type", "observer");
        out.put("host", "localhost");
        out.put("port", 14300);
        out.put("tls", m);
        Map<String, Object> root = TestConfigs.root("tls-beat", 1);
        root.put("outputs", List.of(out));
        root.remove("output");
        TestConfigs.addInput(root, "x", List.of(dir.resolve("x.log").toString()));
        return BeatConfig.fromMap(root).outputs.get(0).tls;
    }

    private static LogEvent event(String msg) {
        return LogEvent.builder().timestampMillis(1700000000000L).level("INFO")
                .logger("app").message(msg).build();
    }

    @AfterEach
    void clearPasswords() {
        System.clearProperty("Z_BEAT_TLS_KEYSTORE_PASSWORD");
        System.clearProperty("Z_BEAT_TLS_TRUSTSTORE_PASSWORD");
    }

    @Test
    void observer输出mTLS带客户端证书能投递() throws Exception {
        System.setProperty("Z_BEAT_TLS_TRUSTSTORE_PASSWORD", PASS);
        System.setProperty("Z_BEAT_TLS_KEYSTORE_PASSWORD", PASS);
        SSLContext serverCtx = sslContext(serverStore, serverTrust);
        try (FakeCollector collector = new FakeCollector(0, "tls-token", serverCtx, true).start()) {
            SSLContext clientCtx = TlsSupport.create(tls(true));
            try (CollectorClient client = new CollectorClient("localhost", collector.port(),
                    "tls-token", 3000, clientCtx)) {
                client.sendLogs(LogBatch.of("inst-1", List.of(event("hello-tls"))));
                client.sendHeartbeat("inst-1");
                List<LogEvent> got = collector.awaitEvents(1, 3000);
                assertEquals(1, got.size());
                assertEquals("hello-tls", got.get(0).message());
                assertEquals(1, collector.authOk.get());
                assertEquals(FrameType.AUTH, collector.frames.get(0).type());
            }
        }
    }

    @Test
    void observer输出未配客户端证书时mTLS握手失败() throws Exception {
        System.setProperty("Z_BEAT_TLS_TRUSTSTORE_PASSWORD", PASS);
        SSLContext serverCtx = sslContext(serverStore, serverTrust);
        try (FakeCollector collector = new FakeCollector(0, null, serverCtx, true).start()) {
            SSLContext clientCtx = TlsSupport.create(tls(false));
            try (CollectorClient client = new CollectorClient("localhost", collector.port(),
                    null, 2000, clientCtx)) {
                IOException observed = null;
                long deadline = System.currentTimeMillis() + 3000;
                for (int i = 0; i < 40 && observed == null && System.currentTimeMillis() < deadline; i++) {
                    try {
                        client.sendLogs(LogBatch.of("inst-1", List.of(event("no-cert-" + i))));
                    } catch (IOException e) {
                        observed = e;
                    }
                    Thread.sleep(20);
                }
                assertTrue(observed != null, "mTLS 服务端拒绝无客户端证书的连接");
            }
            Thread.sleep(100);
            assertTrue(collector.frames.isEmpty(), "握手未通过不应收到任何帧");
            assertTrue(collector.events.isEmpty());
        }
    }

    @Test
    void http输出mTLS带客户端证书能POST() throws Exception {
        System.setProperty("Z_BEAT_TLS_TRUSTSTORE_PASSWORD", PASS);
        System.setProperty("Z_BEAT_TLS_KEYSTORE_PASSWORD", PASS);
        SSLContext serverCtx = sslContext(serverStore, serverTrust);
        AtomicReference<String> received = new AtomicReference<>();
        AtomicInteger status = new AtomicInteger(0);
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(serverCtx) {
            @Override
            public void configure(HttpsParameters params) {
                SSLParameters p = serverCtx.getDefaultSSLParameters();
                p.setNeedClientAuth(true);
                params.setSSLParameters(p);
            }
        });
        server.createContext("/ingest", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            received.set(new String(body, StandardCharsets.UTF_8));
            status.set(200);
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            SSLContext clientCtx = TlsSupport.create(tls(true));
            String url = "https://localhost:" + server.getAddress().getPort() + "/ingest";
            HttpOutput output = new HttpOutput(url, null, "Authorization", Map.of(), 3000,
                    clientCtx);
            output.sendLogs(LogBatch.of("inst-1", List.of(event("https-ok"))));
            assertEquals(200, status.get());
            assertTrue(received.get().contains("https-ok"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void 证书库口令缺失时报配置错误() {
        Map<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("enabled", true);
        m.put("truststore", clientTrust.toString());
        Map<String, Object> out = new java.util.LinkedHashMap<>();
        out.put("type", "observer");
        out.put("host", "localhost");
        out.put("port", 14300);
        out.put("tls", m);
        Map<String, Object> root = TestConfigs.root("tls-beat", 1);
        root.put("outputs", List.of(out));
        root.remove("output");
        TestConfigs.addInput(root, "x", List.of(dir.resolve("x.log").toString()));
        BeatConfig.Tls cfg = BeatConfig.fromMap(root).outputs.get(0).tls;
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> TlsSupport.create(cfg));
        assertTrue(ex.getMessage().contains("Z_BEAT_TLS_TRUSTSTORE_PASSWORD"));
    }
}
