package com.zifang.z.beat;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.processor.Processor;
import com.zifang.z.beat.processor.ProcessorChain;
import com.zifang.z.beat.processor.ProcessorFactory;
import com.zifang.z.observer.core.model.LogEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 处理器链单元测试：字段增删改、正则抽取/替换、条件丢弃、时间/级别归一化、JSON 解码。 */
class ProcessorTest {

    @SuppressWarnings("unchecked")
    private static ProcessorChain chain(String json) {
        Object raw = JsonUtil.toPlainValue(JsonUtil.parse(json));
        List<Processor> list = ProcessorFactory.build(raw);
        return new ProcessorChain(list);
    }

    private static LogEvent event(String message) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("service", "order");
        return LogEvent.builder().timestampMillis(1700000000000L).level("INFO")
                .logger("app").thread("main").message(message).fields(fields).build();
    }

    @Test
    void 字段类处理器增删改名() {
        ProcessorChain c = chain("["
                + "{\"type\":\"add_fields\",\"fields\":{\"env\":\"prod\",\"service\":\"pay\"}},"
                + "{\"type\":\"rename_fields\",\"mappings\":{\"env\":\"deploy.env\"}},"
                + "{\"type\":\"remove_fields\",\"fields\":[\"deploy.env\",\"thread\"]}"
                + "]");
        LogEvent out = c.apply(event("hello"), new BeatStats());
        assertNotNull(out);
        assertEquals("pay", out.fields().get("service"));
        assertNull(out.fields().get("deploy.env"));
        assertNull(out.thread());
        assertEquals("hello", out.message());
    }

    @Test
    void 正则抽取与替换脱敏() {
        ProcessorChain c = chain("["
                + "{\"type\":\"regex_extract\",\"field\":\"message\","
                + "\"pattern\":\"user=(?<user>\\\\w+) cost=(?<cost>\\\\d+)\",\"prefix\":\"ext.\"},"
                + "{\"type\":\"replace\",\"fields\":[\"message\"],"
                + "\"pattern\":\"token=\\\\S+\",\"replacement\":\"token=***\"}"
                + "]");
        LogEvent out = c.apply(event("user=alice cost=42 token=secret123 done"), new BeatStats());
        assertEquals("alice", out.fields().get("ext.user"));
        assertEquals("42", out.fields().get("ext.cost"));
        assertEquals("user=alice cost=42 token=*** done", out.message());
    }

    @Test
    void 正则不匹配时事件原样保留() {
        ProcessorChain c = chain("[{\"type\":\"regex_extract\",\"pattern\":\"id=(?<id>\\\\d+)\"}]");
        LogEvent out = c.apply(event("nothing"), new BeatStats());
        assertNotNull(out);
        assertNull(out.fields().get("id"));
    }

    @Test
    void 行列过滤与条件丢弃() {
        ProcessorChain c = chain("["
                + "{\"type\":\"exclude_lines\",\"patterns\":[\"healthcheck\"]},"
                + "{\"type\":\"drop_event\",\"when\":{\"field\":\"level\",\"equals\":\"DEBUG\"}},"
                + "{\"type\":\"drop_event\",\"when\":{\"any\":["
                + "{\"field\":\"service\",\"equals\":\"noise\"},"
                + "{\"all\":[{\"field\":\"message\",\"contains\":\"ping\"},{\"field\":\"service\",\"exists\":true}]}"
                + "]}}"
                + "]");
        BeatStats stats = new BeatStats();
        assertNull(c.apply(event("GET /healthcheck 200"), stats));
        LogEvent debug = LogEvent.builder().timestampMillis(1L).level("DEBUG").logger("a").message("x")
                .fields(Map.of()).build();
        assertNull(c.apply(debug, stats));
        assertNull(c.apply(event("ping from service"), stats));
        assertNotNull(c.apply(event("paid order created"), stats));
        assertEquals(0, stats.processorDropped());
    }

    @Test
    void include_lines只保留命中行() {
        ProcessorChain c = chain("[{\"type\":\"include_lines\",\"patterns\":[\"ERROR\",\"WARN\"]}]");
        assertNotNull(c.apply(event("WARN slow query"), new BeatStats()));
        assertNull(c.apply(event("INFO all good"), new BeatStats()));
    }

    @Test
    void timestamp解析多种格式() {
        LogEvent iso = chain("[{\"type\":\"timestamp\",\"format\":\"iso8601\"}]")
                .apply(event("2026-01-02T03:04:05.678Z boot"), new BeatStats());
        assertEquals(Instant.parse("2026-01-02T03:04:05.678Z").toEpochMilli(), iso.timestampMillis());

        LogEvent custom = chain("[{\"type\":\"timestamp\",\"pattern\":\"^\\\\[(?<ts>[^]]+)]\","
                + "\"format\":\"yyyy-MM-dd HH:mm:ss\",\"timezone\":\"Asia/Shanghai\"}]")
                .apply(event("[2026-01-02 11:00:00] start"), new BeatStats());
        assertEquals(Instant.parse("2026-01-02T03:00:00Z").toEpochMilli(), custom.timestampMillis());

        LogEvent epoch = chain("[{\"type\":\"timestamp\",\"field\":\"ts\",\"format\":\"epoch_seconds\"}]")
                .apply(LogEvent.builder().timestampMillis(0L).level("INFO").message("x")
                        .fields(Map.of("ts", "1700000000.5")).build(), new BeatStats());
        assertEquals(1700000000500L, epoch.timestampMillis());

        LogEvent miss = chain("[{\"type\":\"timestamp\",\"pattern\":\"x\",\"format\":\"iso8601\"}]")
                .apply(event("no timestamp here"), new BeatStats());
        assertEquals(1700000000000L, miss.timestampMillis());
    }

    @Test
    void level从消息归一化别名() {
        ProcessorChain c = chain("[{\"type\":\"level\",\"field\":\"message\","
                + "\"pattern\":\"\\\\b(?<level>WARNING|ERROR|critical|info|debug)\\\\b\"}]");
        assertEquals("WARN", c.apply(event("WARNING disk almost full"), new BeatStats()).level());
        assertEquals("FATAL", c.apply(event("critical failure"), new BeatStats()).level());
        assertEquals("INFO", c.apply(event("no level marker"), new BeatStats()).level());
    }

    @Test
    void json_decode字段合并并可抽标准属性() {
        ProcessorChain c = chain("[{\"type\":\"json_decode\",\"field\":\"message\","
                + "\"messageKey\":\"msg\",\"levelKey\":\"lvl\",\"timestampKey\":\"ts\"}]");
        LogEvent out = c.apply(event("{\"msg\":\"decoded\",\"lvl\":\"warning\",\"ts\":1700000000123,"
                + "\"orderId\":42,\"nested\":{\"a\":1}}"), new BeatStats());
        assertEquals("decoded", out.message());
        assertEquals("WARN", out.level());
        assertEquals(1700000000123L, out.timestampMillis());
        assertEquals("42", out.fields().get("orderId"));
        assertTrue(out.fields().get("nested").contains("\"a\""));
    }

    @Test
    void host元数据补充主机字段且不覆盖已有值() {
        ProcessorChain c = chain("[{\"type\":\"add_host_metadata\"}]");
        LogEvent out = c.apply(event("x"), new BeatStats());
        assertNotNull(out.fields().get("host.name"));
        assertNotNull(out.fields().get("host.os"));
        LogEvent preset = LogEvent.builder().timestampMillis(1L).level("INFO").message("x")
                .fields(Map.of("host.name", "fixed")).build();
        LogEvent kept = chain("[{\"type\":\"add_host_metadata\"}]").apply(preset, new BeatStats());
        assertEquals("fixed", kept.fields().get("host.name"));
    }

    @Test
    void 处理器异常只计错不丢弃事件() {
        Processor p = new Processor() {
            @Override
            public String type() {
                return "boom";
            }

            @Override
            public LogEvent process(LogEvent event) {
                throw new IllegalStateException("boom");
            }
        };
        ProcessorChain c = new ProcessorChain(List.of(p));
        BeatStats stats = new BeatStats();
        LogEvent out = c.apply(event("still here"), stats);
        assertNotNull(out);
        assertEquals("still here", out.message());
        assertEquals(1, stats.processorErrors());
    }

    @Test
    void 非法处理器配置在加载期报错() {
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"no_such\"}]"));
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"replace\",\"fields\":[\"message\"],\"pattern\":\"(\"}]"));
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"regex_extract\",\"pattern\":\"(\\\\d+)\"}]"));
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"drop_event\"}]"));
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"drop_event\",\"when\":{\"field\":\"a\"}}]"));
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"timestamp\",\"timezone\":\"Mars/Base\"}]"));
        assertThrows(IllegalArgumentException.class, () -> chain("{}"));
    }

    @Test
    void sample按百分比与字段确定性采样() {
        LogEvent e = event("order paid");
        assertNotNull(chain("[{\"type\":\"sample\",\"percent\":100}]").apply(e, new BeatStats()));
        assertNull(chain("[{\"type\":\"sample\",\"percent\":0}]").apply(e, new BeatStats()));
        // 确定性：同一键多次判定结果一致，且 50% 采样在 1000 个键上分布合理
        ProcessorChain c = chain("[{\"type\":\"sample\",\"percent\":50,\"field\":\"userId\"}]");
        int kept = 0;
        for (int i = 0; i < 1000; i++) {
            Map<String, String> fields = new LinkedHashMap<>();
            fields.put("userId", "user-" + i);
            LogEvent ev = LogEvent.builder().timestampMillis(1L).level("INFO").message("m")
                    .fields(fields).build();
            boolean a = c.apply(ev, new BeatStats()) != null;
            boolean b = c.apply(ev, new BeatStats()) != null;
            assertEquals(a, b);
            if (a) kept++;
        }
        assertTrue(kept > 350 && kept < 650, "kept=" + kept);
        // 字段缺失时回退按 message 哈希，行为仍确定
        boolean m1 = c.apply(e, new BeatStats()) != null;
        boolean m2 = c.apply(e, new BeatStats()) != null;
        assertEquals(m1, m2);
    }

    @Test
    void 非法sample配置报错() {
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"sample\",\"percent\":-1}]"));
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"sample\",\"percent\":101}]"));
        assertThrows(IllegalArgumentException.class, () -> chain("[{\"type\":\"sample\",\"percent\":\"abc\"}]"));
    }
}
