package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 3.0 配置项：环境变量展开、多输出、处理器校验、syslog tls、http 输入、格式与队列参数。 */
class BeatConfigV3Test {

    @Test
    void 环境变量展开支持默认值与未定义报错(@TempDir Path dir) throws Exception {
        System.setProperty("Z_BEAT_TEST_INSTANCE", "beat-from-prop");
        try {
            assertEquals("beat-from-prop/a", BeatConfig.expandEnv("${Z_BEAT_TEST_INSTANCE}/a"));
            assertEquals("fallback", BeatConfig.expandEnv("${Z_BEAT_NOT_DEFINED_XYZ:-fallback}"));
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> BeatConfig.expandEnv("${Z_BEAT_NOT_DEFINED_XYZ}"));
            assertTrue(ex.getMessage().contains("Z_BEAT_NOT_DEFINED_XYZ"));

            Map<String, Object> root = TestConfigs.root("placeholder", 14300);
            TestConfigs.addInput(root, "x", List.of(dir.resolve("a.log").toString()));
            Path file = dir.resolve("z-beat.json");
            String json = com.zifang.util.json.JsonUtil.toJsonPretty(root)
                    .replace("\"placeholder\"", "\"${Z_BEAT_TEST_INSTANCE:-p}\"");
            Files.writeString(file, json);
            BeatConfig cfg = BeatConfig.load(file);
            assertEquals("beat-from-prop", cfg.instanceId);
        } finally {
            System.clearProperty("Z_BEAT_TEST_INSTANCE");
        }
    }

    @Test
    void 多输出解析默认id与认证方案(@TempDir Path dir) {
        Map<String, Object> root = TestConfigs.root("multi", 14300);
        root.remove("output");
        TestConfigs.addInput(root, "x", List.of(dir.resolve("a.log").toString()));
        List<Object> outputs = new ArrayList<>();
        Map<String, Object> file = new LinkedHashMap<>();
        file.put("type", "file");
        file.put("path", dir.resolve("out.ndjson").toString());
        outputs.add(file);
        Map<String, Object> search = new LinkedHashMap<>();
        search.put("type", "search");
        search.put("url", "http://127.0.0.1:8891");
        search.put("index", "z-beat-logs");
        search.put("compression", "gzip");
        search.put("batchSize", 100);
        outputs.add(search);
        Map<String, Object> http = new LinkedHashMap<>();
        http.put("url", "http://127.0.0.1:9000/ingest");
        http.put("compression", "gzip");
        outputs.add(http);
        root.put("outputs", outputs);

        BeatConfig cfg = TestConfigs.config(root);
        assertEquals(3, cfg.outputs.size());
        assertEquals("file-0", cfg.outputs.get(0).id);
        assertEquals("search-1", cfg.outputs.get(1).id);
        assertEquals("http-2", cfg.outputs.get(2).id);
        assertEquals("ApiKey", cfg.outputs.get(1).authScheme);
        assertEquals("Z_SEARCH_API_KEY", cfg.outputs.get(1).authTokenEnv);
        assertEquals(100, cfg.outputs.get(1).batchSize);
        assertEquals("gzip", cfg.outputs.get(1).compression);
        assertEquals("http", cfg.outputs.get(2).type);
        assertEquals("Bearer", cfg.outputs.get(2).authScheme);
        // 兼容字段 output 指向第一个输出
        assertEquals("file-0", cfg.output.id);
    }

    @Test
    void 非法配置在加载期报错(@TempDir Path dir) {
        // 重复输出 id
        Map<String, Object> dup = TestConfigs.root("dup", 14300);
        dup.remove("output");
        TestConfigs.addInput(dup, "x", List.of(dir.resolve("a.log").toString()));
        List<Object> outs = new ArrayList<>();
        Map<String, Object> o1 = new LinkedHashMap<>();
        o1.put("type", "file");
        o1.put("id", "same");
        o1.put("path", dir.resolve("1.log").toString());
        Map<String, Object> o2 = new LinkedHashMap<>();
        o2.put("type", "file");
        o2.put("id", "same");
        o2.put("path", dir.resolve("2.log").toString());
        outs.add(o1);
        outs.add(o2);
        dup.put("outputs", outs);
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(dup));

        // 未知处理器类型
        Map<String, Object> badProc = TestConfigs.root("p", 14300);
        Map<String, Object> in = TestConfigs.addInput(badProc, "x", List.of(dir.resolve("a.log").toString()));
        in.put("processors", List.of(Map.of("type", "grok")));
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(badProc));

        // 非法 log format
        Map<String, Object> badFmt = TestConfigs.root("f", 14300);
        Map<String, Object> fin = TestConfigs.addInput(badFmt, "x", List.of(dir.resolve("a.log").toString()));
        fin.put("format", "apache");
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(badFmt));

        // syslog tls 必须有 keystore
        Map<String, Object> tls = TestConfigs.root("t", 14300);
        Map<String, Object> sin = new LinkedHashMap<>();
        sin.put("type", "syslog");
        sin.put("id", "s");
        sin.put("protocol", "tls");
        sin.put("host", "127.0.0.1");
        sin.put("port", 1514);
        sin.put("tls", Map.of("keystore", ""));
        @SuppressWarnings("unchecked")
        List<Object> tlsInputs = (List<Object>) tls.get("inputs");
        tlsInputs.add(sin);
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(tls));

        // http 输入必须有合法端口
        Map<String, Object> httpBad = TestConfigs.root("h", 14300);
        Map<String, Object> hin = new LinkedHashMap<>();
        hin.put("type", "http");
        hin.put("id", "h");
        hin.put("port", 0);
        @SuppressWarnings("unchecked")
        List<Object> inputs = (List<Object>) httpBad.get("inputs");
        inputs.add(hin);
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(httpBad));

        // 输出 url 非法
        Map<String, Object> badUrl = TestConfigs.root("u", 14300);
        badUrl.remove("output");
        TestConfigs.addInput(badUrl, "x", List.of(dir.resolve("a.log").toString()));
        badUrl.put("outputs", List.of(Map.of("type", "search", "url", "ftp://x")));
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(badUrl));
    }

    @Test
    void syslog与http输入和队列参数解析(@TempDir Path dir) {
        Map<String, Object> root = TestConfigs.root("q", 14300);
        root.put("queue", Map.of("capacity", 128, "stopFlushTimeoutMs", 800));
        Map<String, Object> sin = new LinkedHashMap<>();
        sin.put("type", "syslog");
        sin.put("id", "s");
        sin.put("protocol", "tcp");
        sin.put("host", "127.0.0.1");
        sin.put("port", 1514);
        sin.put("framing", "octet-counting");
        @SuppressWarnings("unchecked")
        List<Object> inputs = (List<Object>) root.get("inputs");
        inputs.add(sin);
        Map<String, Object> hin = new LinkedHashMap<>();
        hin.put("type", "http");
        hin.put("id", "h");
        hin.put("host", "127.0.0.1");
        hin.put("port", 18080);
        hin.put("path", "/logs");
        hin.put("authTokenEnv", "Z_BEAT_HTTP_INPUT_TOKEN");
        inputs.add(hin);
        BeatConfig cfg = TestConfigs.config(root);
        assertEquals(128, cfg.queue.capacity);
        assertEquals(800L, cfg.queue.stopFlushTimeoutMs);
        assertEquals("octet-counting", cfg.inputs.get(0).framing);
        assertEquals("/logs", cfg.inputs.get(1).httpPath);
        assertEquals("Z_BEAT_HTTP_INPUT_TOKEN", cfg.inputs.get(1).authTokenEnv);
        assertFalse(cfg.inputs.get(1).processors.iterator().hasNext());
        assertFalse(cfg.spool.enabled && cfg.spool.maxBytes <= 0);
    }
}
