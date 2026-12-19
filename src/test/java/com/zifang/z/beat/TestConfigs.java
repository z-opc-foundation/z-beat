package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;
import com.zifang.util.json.JsonUtil;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class TestConfigs {

    private TestConfigs() {
    }

    static Map<String, Object> root(String instanceId, int port) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("instanceId", instanceId);
        Map<String, Object> output = new LinkedHashMap<>();
        output.put("host", "127.0.0.1");
        output.put("port", port);
        output.put("authTokenEnv", "");
        output.put("authTokenFile", "");
        output.put("connectTimeoutMs", 500);
        output.put("batchSize", 64);
        output.put("flushIntervalMs", 50);
        output.put("retryBackoffMs", 50);
        output.put("maxRetryBackoffMs", 200);
        output.put("heartbeatIntervalMs", 100);
        root.put("output", output);
        Map<String, Object> http = new LinkedHashMap<>();
        http.put("enabled", false);
        http.put("host", "127.0.0.1");
        http.put("port", 0);
        root.put("http", http);
        List<Object> inputs = new ArrayList<>();
        root.put("inputs", inputs);
        return root;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> addInput(Map<String, Object> root, String id, List<String> paths) {
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("type", "log");
        input.put("id", id);
        input.put("paths", paths);
        input.put("scanIntervalMs", 30);
        input.put("closeInactiveMs", 60000);
        ((List<Object>) root.get("inputs")).add(input);
        return input;
    }

    @SuppressWarnings("unchecked")
    static BeatConfig config(Map<String, Object> root) {
        Object plain = JsonUtil.toPlainValue(JsonUtil.parse(JsonUtil.toJson(root)));
        return BeatConfig.fromMap((Map<String, Object>) plain);
    }

    static Path writeConfig(Path dir, Map<String, Object> root) throws IOException {
        Path file = dir.resolve("z-beat.json");
        Files.write(file, JsonUtil.toJsonPretty(root).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return file;
    }
}
