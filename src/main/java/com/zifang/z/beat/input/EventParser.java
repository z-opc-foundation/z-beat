package com.zifang.z.beat.input;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.observer.core.model.LogEvent;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 把原始文本/JSON 行归一化成 LogEvent（JSON 抽取、时间戳解析、静态字段合并）。 */
final class EventParser {

    private EventParser() {
    }

    static LogEvent build(String inputId, String rawText, Map<String, String> staticFields,
                          BeatConfig.JsonOptions json, Map<String, String> extraFields,
                          BeatStats stats, String defaultLevel, String thread) {
        long now = System.currentTimeMillis();
        String message = rawText;
        String level = defaultLevel == null ? "INFO" : defaultLevel;
        long timestamp = now;
        Map<String, String> fields = new LinkedHashMap<>();
        if (staticFields != null) {
            fields.putAll(staticFields);
        }
        if (extraFields != null) {
            fields.putAll(extraFields);
        }
        if (json != null && json.enabled && rawText != null && rawText.startsWith("{")) {
            try {
                Object plain = JsonUtil.toPlainValue(JsonUtil.parse(rawText));
                if (!(plain instanceof Map)) {
                    throw new IllegalArgumentException("不是 JSON 对象");
                }
                @SuppressWarnings("unchecked")
                Map<String, Object> parsed = (Map<String, Object>) plain;
                Object msgVal = parsed.get(json.messageKey);
                if (msgVal != null) {
                    message = String.valueOf(msgVal);
                }
                Object lvlVal = parsed.get(json.levelKey);
                if (lvlVal != null && !String.valueOf(lvlVal).trim().isEmpty()) {
                    level = String.valueOf(lvlVal).trim().toUpperCase();
                }
                Long parsedTs = parseTimestamp(parsed.get(json.timestampKey));
                if (parsedTs != null) {
                    timestamp = parsedTs;
                }
                for (Map.Entry<String, Object> e : parsed.entrySet()) {
                    String k = e.getKey();
                    if (k == null || e.getValue() == null) continue;
                    if (k.equals(json.messageKey) || k.equals(json.levelKey)
                            || k.equals(json.timestampKey)) {
                        continue;
                    }
                    Object v = e.getValue();
                    fields.put(k, v instanceof Map || v instanceof List ? JsonUtil.toJson(v) : String.valueOf(v));
                }
            } catch (RuntimeException e) {
                if (stats != null) {
                    stats.addJsonParseFailure();
                }
            }
        }
        return LogEvent.builder()
                .timestampMillis(timestamp)
                .level(level)
                .logger(inputId)
                .thread(thread == null ? "z-beat" : thread)
                .message(message == null ? "" : message)
                .fields(fields)
                .build();
    }

    static Long parseTimestamp(Object v) {
        if (v == null) return null;
        if (v instanceof Number) {
            long n = ((Number) v).longValue();
            if (n <= 0) return null;
            // 13 位以上按毫秒；否则可能是秒级 epoch
            return n < 100_000_000_000L ? n * 1000L : n;
        }
        String s = String.valueOf(v).trim();
        if (s.isEmpty()) return null;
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
