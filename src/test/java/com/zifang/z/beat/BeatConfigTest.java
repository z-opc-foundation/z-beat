package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BeatConfigTest {

    @TempDir
    Path dir;

    @Test
    void 加载完整配置并解析默认值与密钥文件() throws Exception {
        Path tokenFile = dir.resolve("token");
        Files.write(tokenFile, "  file-token \n".getBytes(StandardCharsets.UTF_8));
        Map<String, Object> root = TestConfigs.root("host-a", 14300);
        @SuppressWarnings("unchecked")
        Map<String, Object> http = (Map<String, Object>) root.get("http");
        http.put("enabled", true);
        http.put("port", 5066);
        Map<String, Object> output = (Map<String, Object>) root.get("output");
        output.put("authTokenFile", tokenFile.toString());
        output.put("batchSize", 100);
        output.put("flushIntervalMs", 250);
        Map<String, Object> in = TestConfigs.addInput(root, "app", List.of("/tmp/*.log"));
        in.put("fields", Map.of("service", "demo"));
        Path file = TestConfigs.writeConfig(dir, root);

        BeatConfig config = BeatConfig.load(file);
        assertEquals("host-a", config.instanceId);
        assertEquals("127.0.0.1", config.output.host);
        assertEquals(14300, config.output.port);
        assertEquals(100, config.output.batchSize);
        assertEquals(250L, config.output.flushIntervalMs);
        assertEquals(1, config.inputs.size());
        assertEquals("app", config.inputs.get(0).id);
        assertEquals("demo", config.inputs.get(0).fields.get("service"));
        assertEquals("data/registry.json", config.registry.path);
        assertTrue(config.http.enabled);
        assertEquals(5066, config.http.port);
        assertEquals("file-token", config.output.resolveAuthToken());
    }

    @Test
    void 环境变量与系统属性均可提供密钥() {
        Map<String, Object> root = TestConfigs.root("host-b", 14300);
        @SuppressWarnings("unchecked")
        Map<String, Object> output = (Map<String, Object>) root.get("output");
        output.put("authTokenEnv", "Z_BEAT_TEST_TOKEN_CFG");
        TestConfigs.addInput(root, "app", List.of("/tmp/*.log"));
        BeatConfig config = TestConfigs.config(root);
        System.setProperty("Z_BEAT_TEST_TOKEN_CFG", "prop-token");
        try {
            assertEquals("prop-token", config.output.resolveAuthToken());
        } finally {
            System.clearProperty("Z_BEAT_TEST_TOKEN_CFG");
        }
        assertNull(config.output.resolveAuthToken());
    }

    @Test
    void 校验非法配置() {
        Map<String, Object> empty = TestConfigs.root("x", 14300);
        assertThrows(IllegalArgumentException.class, () -> BeatConfig.fromMap(empty));

        Map<String, Object> badPort = TestConfigs.root("x", 70000);
        TestConfigs.addInput(badPort, "app", List.of("/tmp/*.log"));
        assertThrows(IllegalArgumentException.class, () -> BeatConfig.fromMap(badPort));

        Map<String, Object> badType = TestConfigs.root("x", 14300);
        @SuppressWarnings("unchecked")
        List<Object> inputs = (List<Object>) badType.get("inputs");
        inputs.add(Map.of("type", "tcp", "id", "t", "paths", List.of("/tmp/x")));
        assertThrows(IllegalArgumentException.class, () -> BeatConfig.fromMap(badType));

        Map<String, Object> badRegex = TestConfigs.root("x", 14300);
        Map<String, Object> in = TestConfigs.addInput(badRegex, "app", List.of("/tmp/*.log"));
        in.put("multiline", Map.of("pattern", "[unclosed"));
        assertThrows(IllegalArgumentException.class, () -> BeatConfig.fromMap(badRegex));

        Map<String, Object> missingNoHost = TestConfigs.root("x", 14300);
        @SuppressWarnings("unchecked")
        Map<String, Object> out = (Map<String, Object>) missingNoHost.get("output");
        out.put("host", "");
        TestConfigs.addInput(missingNoHost, "app", List.of("/tmp/*.log"));
        assertThrows(IllegalArgumentException.class, () -> BeatConfig.fromMap(missingNoHost));

        Map<String, Object> missingTokenFile = TestConfigs.root("x", 14300);
        @SuppressWarnings("unchecked")
        Map<String, Object> out2 = (Map<String, Object>) missingTokenFile.get("output");
        out2.put("authTokenFile", dir.resolve("nope-token").toString());
        assertThrows(IllegalArgumentException.class,
                () -> BeatConfig.fromMap(missingTokenFile).output.resolveAuthToken());
    }

    @Test
    void 非法json与空文件报配置错误() throws Exception {
        Path bad = dir.resolve("bad.json");
        Files.write(bad, "{not-json".getBytes(StandardCharsets.UTF_8));
        assertThrows(IllegalArgumentException.class, () -> BeatConfig.load(bad));
        Path empty = dir.resolve("empty.json");
        Files.write(empty, "  \n".getBytes(StandardCharsets.UTF_8));
        assertThrows(IllegalArgumentException.class, () -> BeatConfig.load(empty));
        assertNotNull(BeatConfig.load(TestConfigs.writeConfig(dir,
                withInput(TestConfigs.root("ok", 14300)))).instanceId);
    }

    private static Map<String, Object> withInput(Map<String, Object> root) {
        TestConfigs.addInput(root, "app", List.of("/tmp/*.log"));
        return root;
    }
}
