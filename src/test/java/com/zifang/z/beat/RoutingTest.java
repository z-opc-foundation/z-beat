package com.zifang.z.beat;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.observer.core.model.LogEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 输出路由 3.1：按输入白名单 + when 条件分流；被路由排除的文件事件仍以占位推进该输出游标。 */
class RoutingTest {

    @TempDir
    Path dir;

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> readLines(Path file) throws Exception {
        List<Map<String, Object>> out = new ArrayList<>();
        if (!Files.exists(file)) {
            return out;
        }
        for (String line : Files.readAllLines(file)) {
            if (line.trim().isEmpty()) {
                continue;
            }
            out.add((Map<String, Object>) JsonUtil.toPlainValue(JsonUtil.parse(line)));
        }
        return out;
    }

    private static void await(java.util.function.BooleanSupplier cond, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(20);
        }
        assertTrue(cond.getAsBoolean(), "条件在 " + timeoutMs + "ms 内未满足");
    }

    @Test
    void 多输出按输入与条件路由且被过滤输出位点同样推进() throws Exception {
        Path appLog = dir.resolve("app.log");
        Path otherLog = dir.resolve("other.log");
        Files.writeString(appLog,
                "2026-01-02 11:00:00 ERROR boom happened\n"
                        + "2026-01-02 11:00:01 INFO ok\n"
                        + "2026-01-02 11:00:02 WARN slow\n");
        Files.writeString(otherLog, "other service line\n");
        Path allOut = dir.resolve("all.ndjson");
        Path errorsOut = dir.resolve("errors.ndjson");
        Path otherOut = dir.resolve("other.ndjson");

        Map<String, Object> root = TestConfigs.root("route", 14300);
        root.remove("output");
        Map<String, Object> all = new LinkedHashMap<>();
        all.put("type", "file");
        all.put("id", "file-all");
        all.put("path", allOut.toString());
        all.put("batchSize", 64);
        all.put("flushIntervalMs", 20);
        Map<String, Object> errors = new LinkedHashMap<>();
        errors.put("type", "file");
        errors.put("id", "file-errors");
        errors.put("path", errorsOut.toString());
        errors.put("batchSize", 64);
        errors.put("flushIntervalMs", 20);
        errors.put("inputs", List.of("app"));
        errors.put("when", Map.of("field", "level", "equals", "ERROR"));
        Map<String, Object> other = new LinkedHashMap<>();
        other.put("type", "file");
        other.put("id", "file-other");
        other.put("path", otherOut.toString());
        other.put("batchSize", 64);
        other.put("flushIntervalMs", 20);
        other.put("inputs", List.of("other"));
        root.put("outputs", List.of(all, errors, other));
        root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));

        Map<String, Object> appIn = TestConfigs.addInput(root, "app", List.of(appLog.toString()));
        appIn.put("processors", List.of(Map.of("type", "level", "field", "message",
                "pattern", "\\b(?<level>ERROR|WARN|INFO)\\b")));
        TestConfigs.addInput(root, "other", List.of(otherLog.toString()));

        BeatAgent agent = new BeatAgent(TestConfigs.config(root));
        agent.start();
        try {
            await(() -> {
                try {
                    return readLines(allOut).size() >= 4 && readLines(errorsOut).size() >= 1
                            && readLines(otherOut).size() >= 1;
                } catch (Exception e) {
                    return false;
                }
            }, 5000);
            long appSize = Files.size(appLog);
            long otherSize = Files.size(otherLog);
            await(() -> agent.registry().entry(appLog.toString()) != null
                    && agent.registry().entry(appLog.toString()).offset == appSize
                    && agent.registry().entry(otherLog.toString()) != null
                    && agent.registry().entry(otherLog.toString()).offset == otherSize, 5000);

            List<Map<String, Object>> allLines = readLines(allOut);
            assertEquals(4, allLines.size());
            assertEquals(0, agent.stats().output("file-all").filteredEvents());

            List<Map<String, Object>> errLines = readLines(errorsOut);
            assertEquals(1, errLines.size());
            assertEquals("ERROR", errLines.get(0).get("level"));
            assertTrue(String.valueOf(errLines.get(0).get("message")).contains("boom"));
            // app 里 INFO/WARN 2 条 + other 输入 1 条被 file-errors 路由排除
            assertEquals(3, agent.stats().output("file-errors").filteredEvents());

            List<Map<String, Object>> otherLines = readLines(otherOut);
            assertEquals(1, otherLines.size());
            assertEquals("other service line", otherLines.get(0).get("message"));
            // app 输入 3 条被 file-other 路由排除，但位点仍被占位推进到文件尾
            assertEquals(3, agent.stats().output("file-other").filteredEvents());
        } finally {
            agent.stop();
        }
    }

    @Test
    void 路由配置错误在加载期报错() {
        Map<String, Object> badInputs = TestConfigs.root("r1", 14300);
        badInputs.remove("output");
        TestConfigs.addInput(badInputs, "app", List.of(dir.resolve("a.log").toString()));
        Map<String, Object> o1 = new LinkedHashMap<>();
        o1.put("type", "file");
        o1.put("id", "f1");
        o1.put("path", dir.resolve("o1.ndjson").toString());
        o1.put("inputs", List.of("no-such-input"));
        badInputs.put("outputs", List.of(o1));
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(badInputs));

        Map<String, Object> badWhen = TestConfigs.root("r2", 14300);
        badWhen.remove("output");
        TestConfigs.addInput(badWhen, "app", List.of(dir.resolve("a.log").toString()));
        Map<String, Object> o2 = new LinkedHashMap<>();
        o2.put("type", "file");
        o2.put("id", "f2");
        o2.put("path", dir.resolve("o2.ndjson").toString());
        o2.put("when", Map.of("field", "level"));
        badWhen.put("outputs", List.of(o2));
        assertThrows(IllegalArgumentException.class, () -> TestConfigs.config(badWhen));
    }

    @Test
    void 处理器链与路由组合时丢弃占位仍推进所有输出且不重复投递() throws Exception {
        Path log = dir.resolve("combo.log");
        Files.writeString(log, "DEBUG noisy\nERROR real\n");
        Path out = dir.resolve("combo.ndjson");
        Map<String, Object> root = TestConfigs.root("combo-route", 14300);
        root.remove("output");
        Map<String, Object> file = new LinkedHashMap<>();
        file.put("type", "file");
        file.put("id", "file-0");
        file.put("path", out.toString());
        file.put("batchSize", 64);
        file.put("flushIntervalMs", 20);
        file.put("inputs", List.of("app"));
        file.put("when", Map.of("any", List.of(
                Map.of("field", "level", "equals", "ERROR"),
                Map.of("field", "level", "equals", "WARN"))));
        root.put("outputs", List.of(file));
        root.put("registry", Map.of("path", dir.resolve("data/registry.json").toString()));
        Map<String, Object> in = TestConfigs.addInput(root, "app", List.of(log.toString()));
        in.put("processors", List.of(
                Map.of("type", "level", "field", "message",
                        "pattern", "\\b(?<level>DEBUG|ERROR|WARN)\\b"),
                Map.of("type", "drop_event", "when", Map.of("field", "level", "equals", "DEBUG"))));

        BeatAgent agent = new BeatAgent(TestConfigs.config(root));
        agent.start();
        try {
            await(() -> {
                try {
                    return readLines(out).size() == 1
                            && agent.registry().entry(log.toString()) != null
                            && agent.registry().entry(log.toString()).offset == Files.size(log);
                } catch (Exception e) {
                    return false;
                }
            }, 5000);
            List<Map<String, Object>> lines = readLines(out);
            assertEquals(1, lines.size());
            assertEquals("ERROR", lines.get(0).get("level"));
            assertEquals(1, agent.stats().output("file-0").sentEvents());
            // DEBUG 是处理器丢弃（占位事件不走路由判定），ERROR 命中路由
            assertEquals(0, agent.stats().output("file-0").filteredEvents());
            assertEquals(1, agent.stats().processorDropped());
        } finally {
            agent.stop();
        }
    }
}
