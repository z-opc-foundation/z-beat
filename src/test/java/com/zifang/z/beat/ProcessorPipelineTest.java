package com.zifang.z.beat;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.config.BeatConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 处理器链接入采集链路、容器日志格式、ignoreOlder、cleanInactive 的端到端测试。 */
class ProcessorPipelineTest {

    @TempDir
    Path dir;

    private static Map<String, Object> fileOutputRoot(String id, Path outFile) {
        Map<String, Object> root = TestConfigs.root(id, 14300);
        root.remove("output");
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("type", "file");
        out.put("id", "file-out");
        out.put("path", outFile.toString());
        out.put("batchSize", 64);
        out.put("flushIntervalMs", 20);
        root.put("outputs", List.of(out));
        return root;
    }

    private static List<Map<String, Object>> readLines(Path out) throws Exception {
        List<Map<String, Object>> list = new ArrayList<>();
        if (!Files.exists(out)) {
            return list;
        }
        for (String line : Files.readAllLines(out, StandardCharsets.UTF_8)) {
            if (line.trim().isEmpty()) continue;
            Object plain = JsonUtil.toPlainValue(JsonUtil.parse(line));
            @SuppressWarnings("unchecked")
            Map<String, Object> m = (Map<String, Object>) plain;
            list.add(m);
        }
        return list;
    }

    private static void await(BooleanSupplier cond, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(20);
        }
        assertTrue(cond.getAsBoolean(), "条件在 " + timeoutMs + "ms 内未满足");
    }

    @Test
    void 处理器链端到端生效且被丢弃事件也推进位点() throws Exception {
        Path log = dir.resolve("app.log");
        Path out = dir.resolve("out.ndjson");
        Files.writeString(log,
                "2026-01-02 11:00:00 ERROR token=abc123 user=bob failed\n"
                        + "2026-01-02 11:00:01 DEBUG noisy ignored token=zzz\n"
                        + "2026-01-02 11:00:02 WARN token=xyz slow\n");

        Map<String, Object> root = fileOutputRoot("proc-e2e", out);
        root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));
        Map<String, Object> in = TestConfigs.addInput(root, "app", List.of(log.toString()));
        List<Object> processors = new ArrayList<>();
        processors.add(Map.of("type", "replace", "fields", List.of("message"),
                "pattern", "token=\\S+", "replacement", "token=***"));
        processors.add(Map.of("type", "timestamp",
                "pattern", "^(?<ts>\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2})",
                "format", "yyyy-MM-dd HH:mm:ss", "timezone", "Asia/Shanghai"));
        processors.add(Map.of("type", "level", "field", "message",
                "pattern", "\\b(?<level>ERROR|WARN|INFO|DEBUG)\\b"));
        processors.add(Map.of("type", "drop_event", "when", Map.of("field", "level", "equals", "DEBUG")));
        processors.add(Map.of("type", "regex_extract", "field", "message",
                "pattern", "user=(?<user>\\w+)"));
        processors.add(Map.of("type", "add_fields", "fields", Map.of("env", "prod")));
        processors.add(Map.of("type", "add_host_metadata"));
        in.put("processors", processors);

        BeatAgent agent = new BeatAgent(TestConfigs.config(root));
        agent.start();
        try {
            await(() -> {
                try {
                    return readLines(out).size() >= 2;
                } catch (Exception e) {
                    return false;
                }
            }, 5000);
            long size = Files.size(log);
            await(() -> agent.registry().entry(log.toString()) != null
                    && agent.registry().entry(log.toString()).offset == size, 3000);
            List<Map<String, Object>> lines = readLines(out);
            assertEquals(2, lines.size());
            Map<String, Object> first = lines.get(0);
            assertEquals("ERROR", first.get("level"));
            assertEquals("2026-01-02 11:00:00 ERROR token=*** user=bob failed", first.get("message"));
            assertEquals("bob", first.get("user"));
            assertEquals("prod", first.get("env"));
            assertNotNull(first.get("host.name"));
            assertEquals("2026-01-02T03:00:00Z", first.get("@timestamp"));
            assertEquals(Instant.parse("2026-01-02T03:00:00Z").toEpochMilli(),
                    ((Number) first.get("timestampMillis")).longValue());
            Map<String, Object> second = lines.get(1);
            assertEquals("WARN", second.get("level"));
            assertNull(second.get("user"));
            assertEquals(1, agent.stats().processorDropped());
            assertEquals(2, agent.stats().sentEvents());
        } finally {
            agent.stop();
        }
    }

    @Test
    void cri与dockerJson格式解析() throws Exception {
        Path cri = dir.resolve("cri.log");
        Path docker = dir.resolve("docker.log");
        Path out = dir.resolve("fmt.ndjson");
        Files.writeString(cri,
                "2026-01-02T03:04:05.000000000Z stdout F hello from cri\n"
                        + "2026-01-02T03:04:06.000000000Z stderr P partial-line\n");
        Files.writeString(docker,
                "{\"log\":\"hello from docker\\n\",\"stream\":\"stderr\","
                        + "\"time\":\"2026-01-02T03:04:07.000000000Z\"}\n");

        Map<String, Object> root = fileOutputRoot("fmt", out);
        Map<String, Object> inCri = TestConfigs.addInput(root, "cri", List.of(cri.toString()));
        inCri.put("format", "cri");
        Map<String, Object> inDocker = TestConfigs.addInput(root, "docker", List.of(docker.toString()));
        inDocker.put("format", "docker-json");

        BeatAgent agent = new BeatAgent(TestConfigs.config(root));
        agent.start();
        try {
            await(() -> {
                try {
                    return readLines(out).size() >= 3;
                } catch (Exception e) {
                    return false;
                }
            }, 5000);
            List<Map<String, Object>> lines = readLines(out);
            assertEquals(3, lines.size());
            Map<String, Object> criLine = lines.stream().filter(m -> "hello from cri".equals(m.get("message")))
                    .findFirst().orElseThrow();
            assertEquals("stdout", criLine.get("container.stream"));
            assertEquals(Instant.parse("2026-01-02T03:04:05Z").toEpochMilli(),
                    ((Number) criLine.get("timestampMillis")).longValue());
            Map<String, Object> partial = lines.stream().filter(m -> "partial-line".equals(m.get("message")))
                    .findFirst().orElseThrow();
            assertEquals("true", partial.get("log.partial"));
            assertEquals("stderr", partial.get("container.stream"));
            Map<String, Object> dockerLine = lines.stream()
                    .filter(m -> "hello from docker".equals(m.get("message"))).findFirst().orElseThrow();
            assertEquals("stderr", dockerLine.get("container.stream"));
            assertEquals(Instant.parse("2026-01-02T03:04:07Z").toEpochMilli(),
                    ((Number) dockerLine.get("timestampMillis")).longValue());
        } finally {
            agent.stop();
        }
    }

    @Test
    void ignoreOlder跳过历史内容只读新追加行() throws Exception {
        Path log = dir.resolve("old.log");
        Path out = dir.resolve("old.ndjson");
        Files.writeString(log, "history line should be skipped\n");
        long old = System.currentTimeMillis() - 3600_000L;
        Files.setLastModifiedTime(log, FileTime.fromMillis(old));

        Map<String, Object> root = fileOutputRoot("ignore-old", out);
        Map<String, Object> in = TestConfigs.addInput(root, "old", List.of(log.toString()));
        in.put("ignoreOlderMs", 60_000);
        BeatAgent agent = new BeatAgent(TestConfigs.config(root));
        agent.start();
        try {
            Thread.sleep(300);
            assertTrue(readLines(out).isEmpty(), "过旧文件的历史内容不应被补发");
            Files.writeString(log, "fresh line after append\n", java.nio.file.StandardOpenOption.APPEND);
            await(() -> {
                try {
                    return readLines(out).size() >= 1;
                } catch (Exception e) {
                    return false;
                }
            }, 5000);
            List<Map<String, Object>> lines = readLines(out);
            assertEquals(1, lines.size());
            assertEquals("fresh line after append", lines.get(0).get("message"));
        } finally {
            agent.stop();
        }
    }

    @Test
    void cleanInactive清理已删除文件的位点条目() throws Exception {
        Path log = dir.resolve("gone.log");
        Path out = dir.resolve("gone.ndjson");
        Files.writeString(log, "one line\n");
        Map<String, Object> root = fileOutputRoot("clean-inactive", out);
        root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));
        Map<String, Object> in = TestConfigs.addInput(root, "gone", List.of(log.toString()));
        in.put("cleanInactiveMs", 1);
        BeatConfig cfg = TestConfigs.config(root);
        BeatAgent agent = new BeatAgent(cfg);
        agent.start();
        try {
            await(() -> {
                try {
                    return readLines(out).size() >= 1
                            && agent.registry().entry(log.toString()) != null;
                } catch (Exception e) {
                    return false;
                }
            }, 5000);
        } finally {
            agent.stop();
        }
        assertNotNull(agent.registry().entry(log.toString()));
        Files.delete(log);
        Thread.sleep(5);

        BeatAgent second = new BeatAgent(cfg);
        second.start();
        try {
            await(() -> second.registry().entry(log.toString()) == null, 3000);
            assertFalse(second.registry().paths().contains(log.toString()));
        } finally {
            second.stop();
        }
    }
}
