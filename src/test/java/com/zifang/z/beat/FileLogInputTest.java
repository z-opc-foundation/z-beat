package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.input.FileLogInput;
import com.zifang.z.beat.pipeline.QueuedEvent;
import com.zifang.z.beat.registry.FileRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileLogInputTest {

    @TempDir
    Path dir;

    private static List<QueuedEvent> newList() {
        return new ArrayList<>();
    }

    private FileLogInput inputFor(BeatConfig config, FileRegistry registry, List<QueuedEvent> out) {
        return new FileLogInput(config.inputs.get(0), registry, new BeatStats(), out::add);
    }

    private void applyCheckpoints(FileRegistry registry, List<QueuedEvent> events) {
        for (QueuedEvent q : events) {
            registry.apply(q.checkpoint.path, q.checkpoint.fileKey, q.checkpoint.offset);
        }
    }

    @Test
    void 只读完整行且重启从确认位点续读() throws Exception {
        Path log = dir.resolve("app.log");
        Files.write(log, "line-1\nline-2\npartial".getBytes(StandardCharsets.UTF_8));
        Map<String, Object> root = TestConfigs.root("t1", 14300);
        TestConfigs.addInput(root, "app", List.of(dir.resolve("*.log").toString()));
        BeatConfig config = TestConfigs.config(root);
        FileRegistry registry = new FileRegistry(dir.resolve("registry.json"));
        List<QueuedEvent> events = newList();
        FileLogInput input = inputFor(config, registry, events);

        input.pollOnce(System.currentTimeMillis());
        assertEquals(List.of("line-1", "line-2"), messages(events));
        assertEquals("app", events.get(0).event.logger());
        assertEquals("INFO", events.get(0).event.level());
        assertEquals(log.toAbsolutePath().normalize().toString(),
                events.get(0).event.fields().get("log.file.path"));
        applyCheckpoints(registry, events);

        // 模拟重启：新 input + 同一 registry，不重复读已确认行
        List<QueuedEvent> events2 = newList();
        FileLogInput restarted = inputFor(config, registry, events2);
        restarted.pollOnce(System.currentTimeMillis());
        assertTrue(events2.isEmpty(), "已确认位点之后没有新内容时不应重读");

        // 半行补齐后发出
        Files.write(log, "ial\nline-4\n".getBytes(StandardCharsets.UTF_8),
                java.nio.file.StandardOpenOption.APPEND);
        restarted.pollOnce(System.currentTimeMillis());
        // 上次未确认的半行从位点重读，与后来补上的字节拼成同一行（至少一次语义）
        assertEquals(List.of("partialial", "line-4"), messages(events2));
    }

    @Test
    void 多行按起始行合并且超时冲刷() throws Exception {
        Path log = dir.resolve("multi.log");
        Files.write(log, ("2026-12-19 10:00:00 ERROR boom\n"
                + "  at com.demo.Foo(Foo.java:1)\n"
                + "  caused by bar\n"
                + "2026-12-19 10:00:01 INFO ok\n").getBytes(StandardCharsets.UTF_8));
        Map<String, Object> root = TestConfigs.root("t2", 14300);
        Map<String, Object> in = TestConfigs.addInput(root, "app", List.of(log.toString()));
        Map<String, Object> ml = new java.util.LinkedHashMap<>();
        ml.put("pattern", "^\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}");
        ml.put("negate", false);
        ml.put("maxLines", 10);
        ml.put("timeoutMs", 1000);
        in.put("multiline", ml);
        BeatConfig config = TestConfigs.config(root);
        List<QueuedEvent> events = newList();
        FileLogInput input = inputFor(config, new FileRegistry(dir.resolve("reg.json")), events);
        long now = System.currentTimeMillis();
        input.pollOnce(now);
        assertEquals(1, events.size(), "末尾未遇到下一条起始行的记录先挂起等超时");
        assertEquals("2026-12-19 10:00:00 ERROR boom\n  at com.demo.Foo(Foo.java:1)\n  caused by bar",
                events.get(0).event.message());

        input.pollOnce(now + 1500);
        assertEquals(2, events.size());
        assertEquals("2026-12-19 10:00:01 INFO ok", events.get(1).event.message());
    }

    @Test
    void 启用json解析时抽取字段() throws Exception {
        Path log = dir.resolve("json.log");
        Files.write(log, ("{\"level\":\"error\",\"message\":\"order failed\","
                + "\"timestamp\":1700000000000,\"orderId\":42,\"customer\":{\"id\":7}}\n")
                .getBytes(StandardCharsets.UTF_8));
        Map<String, Object> root = TestConfigs.root("t3", 14300);
        Map<String, Object> in = TestConfigs.addInput(root, "app", List.of(log.toString()));
        in.put("fields", Map.of("service", "order"));
        Map<String, Object> json = new java.util.LinkedHashMap<>();
        json.put("enabled", true);
        in.put("json", json);
        BeatConfig config = TestConfigs.config(root);
        List<QueuedEvent> events = newList();
        FileLogInput input = inputFor(config, new FileRegistry(dir.resolve("reg.json")), events);
        input.pollOnce(System.currentTimeMillis());
        assertEquals(1, events.size());
        assertEquals("order failed", events.get(0).event.message());
        assertEquals("ERROR", events.get(0).event.level());
        assertEquals(1700000000000L, events.get(0).event.timestampMillis());
        assertEquals("order", events.get(0).event.fields().get("service"));
        assertEquals("42", events.get(0).event.fields().get("orderId"));
        assertEquals("{\"id\":7}", events.get(0).event.fields().get("customer"));
        assertNull(events.get(0).event.fields().get("message"));
    }

    @Test
    void 截断后从头读并通知位点重置() throws Exception {
        Path log = dir.resolve("trunc.log");
        Files.write(log, "old-1\nold-2\n".getBytes(StandardCharsets.UTF_8));
        Map<String, Object> root = TestConfigs.root("t4", 14300);
        TestConfigs.addInput(root, "app", List.of(log.toString()));
        BeatConfig config = TestConfigs.config(root);
        FileRegistry registry = new FileRegistry(dir.resolve("reg.json"));
        List<QueuedEvent> first = newList();
        FileLogInput input = inputFor(config, registry, first);
        input.pollOnce(System.currentTimeMillis());
        assertEquals(List.of("old-1", "old-2"), messages(first));
        applyCheckpoints(registry, first);
        assertTrue(registry.offsetFor(log.toString(), first.get(0).checkpoint.fileKey) > 0);

        Files.write(log, "new-1\n".getBytes(StandardCharsets.UTF_8),
                java.nio.file.StandardOpenOption.TRUNCATE_EXISTING);
        FileRegistry registry2 = registry;
        List<QueuedEvent> second = newList();
        FileLogInput input2 = inputFor(config, registry2, second);
        input2.pollOnce(System.currentTimeMillis());
        assertEquals(List.of("new-1"), messages(second));
        applyCheckpoints(registry, second);
        FileRegistry.Entry entry = registry.entry(log.toString());
        assertNotNull(entry);
        assertEquals(6L, entry.offset);
    }

    @Test
    void 轮转后从新文件头开始读() throws Exception {
        Path log = dir.resolve("rotate.log");
        Files.write(log, "before-1\n".getBytes(StandardCharsets.UTF_8));
        Map<String, Object> root = TestConfigs.root("t5", 14300);
        TestConfigs.addInput(root, "app", List.of(log.toString()));
        BeatConfig config = TestConfigs.config(root);
        FileRegistry registry = new FileRegistry(dir.resolve("reg.json"));
        List<QueuedEvent> first = newList();
        FileLogInput input = inputFor(config, registry, first);
        input.pollOnce(System.currentTimeMillis());
        assertEquals(List.of("before-1"), messages(first));
        applyCheckpoints(registry, first);

        Files.move(log, dir.resolve("rotate.log.1"));
        Files.write(log, "after-1\nafter-2\n".getBytes(StandardCharsets.UTF_8));
        List<QueuedEvent> second = newList();
        FileLogInput input2 = inputFor(config, registry, second);
        input2.pollOnce(System.currentTimeMillis());
        assertEquals(List.of("after-1", "after-2"), messages(second));
        assertTrue(!first.get(0).checkpoint.fileKey.equals(second.get(0).checkpoint.fileKey),
                "轮转后 fileKey 应变化");
    }

    @Test
    void glob支持递归目录() throws Exception {
        Path nested = dir.resolve("a/b");
        Files.createDirectories(nested);
        Path deep = nested.resolve("x.log");
        Files.write(deep, "nested\n".getBytes(StandardCharsets.UTF_8));
        Files.write(dir.resolve("root.log"), "root\n".getBytes(StandardCharsets.UTF_8));
        Map<String, Object> root = TestConfigs.root("t6", 14300);
        TestConfigs.addInput(root, "app", List.of(dir.resolve("**/*.log").toString()));
        BeatConfig config = TestConfigs.config(root);
        List<QueuedEvent> events = newList();
        FileLogInput input = inputFor(config, new FileRegistry(dir.resolve("reg.json")), events);
        input.pollOnce(System.currentTimeMillis());
        List<String> msgs = new ArrayList<>(messages(events));
        msgs.sort(String::compareTo);
        assertEquals(List.of("nested", "root"), msgs);
    }

    private static List<String> messages(List<QueuedEvent> events) {
        List<String> out = new ArrayList<>();
        for (QueuedEvent q : events) {
            out.add(q.event.message());
        }
        return out;
    }
}
