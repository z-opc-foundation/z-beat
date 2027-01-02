package com.zifang.z.beat.processor;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.observer.core.model.LogEvent;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * {@code json_decode}：把任意字段里的 JSON 对象解码并合并进事件字段。
 *
 * <p>配置：{@code field}（默认 message）、可选 {@code messageKey / levelKey / timestampKey}
 * 把对应键抽成事件的 message / level / timestamp（与输入级 {@code json} 选项同义，
 * 但作用于处理器链中间的任意字段）。非 JSON 或非对象时原样保留。</p>
 */
public final class JsonDecodeProcessor implements Processor {

    private final String field;
    private final String messageKey;
    private final String levelKey;
    private final String timestampKey;

    public JsonDecodeProcessor(String field, String messageKey, String levelKey, String timestampKey) {
        this.field = field;
        this.messageKey = messageKey == null ? "" : messageKey;
        this.levelKey = levelKey == null ? "" : levelKey;
        this.timestampKey = timestampKey == null ? "" : timestampKey;
    }

    @Override
    public String type() {
        return "json_decode";
    }

    @Override
    public LogEvent process(LogEvent event) {
        String text = EventUtil.get(event, field);
        if (text == null) {
            return event;
        }
        String trimmed = text.trim();
        if (!trimmed.startsWith("{")) {
            return event;
        }
        Object plain;
        try {
            plain = JsonUtil.toPlainValue(JsonUtil.parse(trimmed));
        } catch (RuntimeException e) {
            return event;
        }
        if (!(plain instanceof Map)) {
            return event;
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> parsed = (Map<String, Object>) plain;
        Map<String, String> merged = new LinkedHashMap<>(event.fields());
        LogEvent current = event;
        for (Map.Entry<String, Object> e : parsed.entrySet()) {
            String k = e.getKey();
            Object v = e.getValue();
            if (k == null || v == null) {
                continue;
            }
            if (!messageKey.isEmpty() && k.equals(messageKey)) {
                current = EventUtil.withAttribute(current, "message", String.valueOf(v));
                continue;
            }
            if (!levelKey.isEmpty() && k.equals(levelKey)) {
                String norm = LevelProcessor.normalize(String.valueOf(v));
                if (norm != null) {
                    current = EventUtil.withAttribute(current, "level", norm);
                }
                continue;
            }
            if (!timestampKey.isEmpty() && k.equals(timestampKey)) {
                Long ts = parseTimestamp(v);
                if (ts != null) {
                    current = EventUtil.withTimestamp(current, ts);
                }
                continue;
            }
            merged.put(k, v instanceof Map || v instanceof java.util.List ? JsonUtil.toJson(v)
                    : String.valueOf(v));
        }
        return EventUtil.withFields(current, merged);
    }

    private static Long parseTimestamp(Object v) {
        if (v == null) {
            return null;
        }
        if (v instanceof Number) {
            long n = ((Number) v).longValue();
            if (n <= 0) {
                return null;
            }
            return n < 100_000_000_000L ? n * 1000L : n;
        }
        String s = String.valueOf(v).trim();
        if (s.isEmpty()) {
            return null;
        }
        try {
            long n = Long.parseLong(s);
            return n < 100_000_000_000L ? n * 1000L : n;
        } catch (NumberFormatException ignored) {
            // fallthrough
        }
        try {
            return Instant.parse(s).toEpochMilli();
        } catch (RuntimeException ignored) {
            // fallthrough
        }
        try {
            return OffsetDateTime.parse(s).toInstant().toEpochMilli();
        } catch (RuntimeException ignored) {
            // fallthrough
        }
        try {
            return LocalDateTime.parse(s).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        } catch (RuntimeException ignored) {
            return null;
        }
    }
}
