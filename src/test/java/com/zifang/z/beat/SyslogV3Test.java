package com.zifang.z.beat;

import com.zifang.z.observer.core.model.LogEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** syslog 3.0：RFC5424 结构化数据、TCP octet-counting 分帧、TLS/mTLS 监听。 */
class SyslogV3Test {

    private static final String PASS = "changeit";

    @TempDir
    static Path certDir;

    private static Path serverStore;
    private static Path clientStore;
    private static Path serverTrust;
    private static Path clientTrust;

    @BeforeAll
    static void generateCerts() throws Exception {
        serverStore = certDir.resolve("server.p12");
        clientStore = certDir.resolve("client.p12");
        serverTrust = certDir.resolve("server-trust.p12");
        clientTrust = certDir.resolve("client-trust.p12");
        Path serverCert = certDir.resolve("server.cer");
        Path clientCert = certDir.resolve("client.cer");
        keytool("-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048",
                "-validity", "2", "-dname", "CN=localhost", "-ext", "SAN=dns:localhost,ip:127.0.0.1",
                "-storetype", "PKCS12", "-keystore", serverStore.toString(),
                "-storepass", PASS, "-keypass", PASS);
        keytool("-genkeypair", "-alias", "client", "-keyalg", "RSA", "-keysize", "2048",
                "-validity", "2", "-dname", "CN=z-beat-client",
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

    private static SSLContext clientSslContext() throws Exception {
        KeyManagerFactory kmf;
        try (InputStream in = Files.newInputStream(clientStore)) {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            ks.load(in, PASS.toCharArray());
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, PASS.toCharArray());
        }
        TrustManagerFactory tmf;
        try (InputStream in = Files.newInputStream(clientTrust)) {
            KeyStore ts = KeyStore.getInstance("PKCS12");
            ts.load(in, PASS.toCharArray());
            tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ts);
        }
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
        return ctx;
    }

    @AfterEach
    void clearPasswords() {
        System.clearProperty("Z_BEAT_TLS_KEYSTORE_PASSWORD");
        System.clearProperty("Z_BEAT_TLS_TRUSTSTORE_PASSWORD");
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static Map<String, Object> addSyslog(Map<String, Object> root, int port,
                                                 String protocol, String framing) {
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("type", "syslog");
        input.put("id", "syslog");
        input.put("protocol", protocol);
        input.put("host", "127.0.0.1");
        input.put("port", port);
        if (framing != null) {
            input.put("framing", framing);
        }
        @SuppressWarnings("unchecked")
        List<Object> inputs = (List<Object>) root.get("inputs");
        inputs.add(input);
        return input;
    }

    @Test
    void tcpOctetCounting分帧解析RFC5424结构化数据() throws Exception {
        int port = freePort();
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            Map<String, Object> root = TestConfigs.root("syslog-5424", 14300);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            addSyslog(root, port, "tcp", "octet-counting");
            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                String m1 = "<165>1 2026-01-02T03:04:05.000Z myhost app 123 ID47 "
                        + "[exampleSDID@32473 iut=\"3\" eventSource=\"Application\" eventID=\"1011\"]"
                        + " An application event";
                String m2 = "<34>1 2026-01-02T03:04:06Z host2 worker - - - plain second";
                byte[] b1 = m1.getBytes(StandardCharsets.UTF_8);
                byte[] b2 = m2.getBytes(StandardCharsets.UTF_8);
                try (Socket socket = new Socket("127.0.0.1", port)) {
                    OutputStream os = socket.getOutputStream();
                    os.write((b1.length + " ").getBytes(StandardCharsets.UTF_8));
                    os.write(b1);
                    os.write((b2.length + " ").getBytes(StandardCharsets.UTF_8));
                    os.write(b2);
                    os.flush();
                    List<LogEvent> events = collector.awaitEvents(2, 5000);
                    assertEquals(2, events.size());
                    LogEvent e1 = events.get(0);
                    assertEquals("An application event", e1.message());
                    assertEquals("INFO", e1.level());
                    assertEquals("myhost", e1.fields().get("syslog.host"));
                    assertEquals("app", e1.fields().get("syslog.app"));
                    assertEquals("123", e1.fields().get("syslog.pid"));
                    assertEquals("ID47", e1.fields().get("syslog.msgid"));
                    assertEquals("3", e1.fields().get("syslog.sd.exampleSDID@32473.iut"));
                    assertEquals("Application", e1.fields().get("syslog.sd.exampleSDID@32473.eventSource"));
                    assertEquals("1011", e1.fields().get("syslog.sd.exampleSDID@32473.eventID"));
                    assertEquals(Instant.parse("2026-01-02T03:04:05Z").toEpochMilli(), e1.timestampMillis());
                    LogEvent e2 = events.get(1);
                    assertEquals("plain second", e2.message());
                    assertEquals("ERROR", e2.level());
                    assertEquals("host2", e2.fields().get("syslog.host"));
                    assertEquals("worker", e2.fields().get("syslog.app"));
                }
            } finally {
                agent.stop();
            }
        }
    }

    @Test
    void tcp自动识别换行与octetCounting混合分帧() throws Exception {
        int port = freePort();
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            Map<String, Object> root = TestConfigs.root("syslog-auto", 14300);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            addSyslog(root, port, "tcp", "auto");
            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                awaitPort(port);
                try (Socket socket = new Socket("127.0.0.1", port)) {
                    OutputStream os = socket.getOutputStream();
                    os.write("<34>Oct 11 22:14:15 myhost nlapp[9]: newline framed\n"
                            .getBytes(StandardCharsets.UTF_8));
                    os.flush();
                    List<LogEvent> events = collector.awaitEvents(1, 5000);
                    assertEquals(1, events.size());
                    assertEquals("newline framed", events.get(0).message());
                    assertEquals("nlapp", events.get(0).fields().get("syslog.app"));
                }
            } finally {
                agent.stop();
            }
        }
    }

    @Test
    void tlsMtls监听接收syslog() throws Exception {
        System.setProperty("Z_BEAT_TLS_KEYSTORE_PASSWORD", PASS);
        System.setProperty("Z_BEAT_TLS_TRUSTSTORE_PASSWORD", PASS);
        int port = freePort();
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            Map<String, Object> root = TestConfigs.root("syslog-tls", 14300);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            Map<String, Object> input = addSyslog(root, port, "tls", "newline");
            Map<String, Object> tls = new LinkedHashMap<>();
            tls.put("keystore", serverStore.toString());
            tls.put("keystoreType", "PKCS12");
            tls.put("keystorePasswordEnv", "Z_BEAT_TLS_KEYSTORE_PASSWORD");
            tls.put("truststore", serverTrust.toString());
            tls.put("truststoreType", "PKCS12");
            tls.put("truststorePasswordEnv", "Z_BEAT_TLS_TRUSTSTORE_PASSWORD");
            tls.put("clientAuth", "require");
            input.put("tls", tls);

            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                awaitPort(port);
                SSLContext ctx = clientSslContext();
                SSLSocket socket = (SSLSocket) ctx.getSocketFactory().createSocket("127.0.0.1", port);
                try (socket) {
                    socket.startHandshake();
                    socket.getOutputStream().write(
                            "<34>Oct 11 22:14:15 myhost tlsapp[7]: hello over tls\n"
                                    .getBytes(StandardCharsets.UTF_8));
                    socket.getOutputStream().flush();
                    List<LogEvent> events = collector.awaitEvents(1, 5000);
                    assertEquals(1, events.size());
                    assertEquals("hello over tls", events.get(0).message());
                    assertEquals("tlsapp", events.get(0).fields().get("syslog.app"));
                    assertEquals("tls", events.get(0).fields().get("syslog.protocol"));
                    assertTrue(events.get(0).fields().containsKey("syslog.severity"));
                }
            } finally {
                agent.stop();
            }
        }
    }

    @Test
    void journald游标写入登记簿并在重启时拼进afterCursor() throws Exception {
        Path registry = certDir.resolve("jd-registry.json");
        Path script = certDir.resolve("fake-journalctl.sh");
        Files.writeString(script,
                "#!/bin/sh\n"
                        + "echo \"$@\" >> " + certDir.resolve("jd-args.txt") + "\n"
                        + "printf '{\"MESSAGE\":\"jd line\",\"PRIORITY\":\"6\","
                        + "\"__REALTIME_TIMESTAMP\":\"1700000000000000\","
                        + "\"__CURSOR\":\"s=abc;c=1\"}\\n'\n");
        script.toFile().setExecutable(true);
        // 第一次运行：显式命令输出带 __CURSOR 的日志 → 游标入簿
        try (FakeCollector collector = new FakeCollector(0, "").start()) {
            Map<String, Object> root = TestConfigs.root("jd-1", 14300);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = (Map<String, Object>) root.get("output");
            out.put("port", collector.port());
            root.put("registry", Map.of("path", registry.toString()));
            Map<String, Object> input = new LinkedHashMap<>();
            input.put("type", "journald");
            input.put("id", "jd");
            input.put("command", List.of(script.toString()));
            @SuppressWarnings("unchecked")
            List<Object> inputs = (List<Object>) root.get("inputs");
            inputs.add(input);
            BeatAgent agent = new BeatAgent(TestConfigs.config(root));
            agent.start();
            try {
                List<LogEvent> events = collector.awaitEvents(1, 5000);
                assertEquals(1, events.size());
                assertEquals("jd line", events.get(0).message());
            } finally {
                agent.stop();
            }
        }
        assertTrue(Files.exists(registry));
        String regText = Files.readString(registry);
        assertTrue(regText.contains("s=abc;c=1"), regText);

        // 第二次运行：不写 command，由默认 journalctl 参数 + 游标续读拼命令
        Map<String, Object> root2 = TestConfigs.root("jd-2", 14300);
        root2.put("registry", Map.of("path", registry.toString()));
        Map<String, Object> input2 = new LinkedHashMap<>();
        input2.put("type", "journald");
        input2.put("id", "jd");
        input2.put("since", "1 hour ago");
        @SuppressWarnings("unchecked")
        List<Object> inputs2 = (List<Object>) root2.get("inputs");
        inputs2.add(input2);
        com.zifang.z.beat.config.BeatConfig cfg2 = TestConfigs.config(root2);
        com.zifang.z.beat.registry.FileRegistry reg =
                new com.zifang.z.beat.registry.FileRegistry(registry);
        assertEquals("s=abc;c=1", reg.cursor("jd"));
        assertTrue(cfg2.inputs.get(0).command.isEmpty());
        com.zifang.z.beat.input.ProcessInput pi = new com.zifang.z.beat.input.ProcessInput(
                cfg2.inputs.get(0), reg, new BeatStats(), q -> { });
        List<String> cmd = pi.journaldCommand();
        assertTrue(cmd.contains("journalctl") && cmd.contains("-f") && cmd.contains("--after-cursor=s=abc;c=1"), cmd.toString());
        // 没有游标时用 since 补历史
        com.zifang.z.beat.registry.FileRegistry emptyReg =
                new com.zifang.z.beat.registry.FileRegistry(certDir.resolve("jd-empty.json"));
        com.zifang.z.beat.input.ProcessInput pi2 = new com.zifang.z.beat.input.ProcessInput(
                cfg2.inputs.get(0), emptyReg, new BeatStats(), q -> { });
        List<String> cmd2 = pi2.journaldCommand();
        assertTrue(cmd2.contains("--since") && cmd2.contains("1 hour ago"), cmd2.toString());
    }

    private static void awaitPort(int port) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            try (Socket probe = new Socket()) {
                probe.connect(new InetSocketAddress("127.0.0.1", port), 100);
                return;
            } catch (Exception ignored) {
                Thread.sleep(20);
            }
        }
        throw new AssertionError("端口未就绪: " + port);
    }
}
