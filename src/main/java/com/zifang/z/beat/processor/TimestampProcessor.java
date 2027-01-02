package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * {@code timestamp}：把文本里的时间解析成事件时间戳（timestampMillis）。
 *
 * <p>配置：{@code field}（默认 message）、可选 {@code pattern}（正则；取命名分组 ts，
 * 没有则取第 1 个分组，再没有取整段匹配）、{@code format}（默认 iso8601；
 * 支持 iso8601 / epoch_seconds / epoch_millis / Java DateTimeFormatter 格式串）、
 * {@code timezone}（默认系统时区）。解析失败保持原时间戳不变。</p>
 */
public final class TimestampProcessor implements Processor {

    private static final Pattern DEFAULT_ISO = Pattern.compile(
            "(?<ts>\\d{4}-\\d{2}-\\d{2}[T ]\\d{2}:\\d{2}:\\d{2}(?:\\.\\d{1,9})?(?:Z|[+-]\\d{2}:\\d{2})?)");
    private static final Pattern DEFAULT_NUMBER = Pattern.compile("(?<ts>-?\\d+(?:\\.\\d+)?)");

    private final String field;
    private final Pattern pattern;
    private final String format;
    private final ZoneId zone;
    private final DateTimeFormatter formatter;

    public TimestampProcessor(String field, Pattern pattern, String format, ZoneId zone) {
        this.field = field;
        this.format = format == null || format.isEmpty() ? "iso8601" : format;
        this.zone = zone;
        if ("iso8601".equals(this.format)) {
            this.pattern = pattern != null ? pattern : DEFAULT_ISO;
            this.formatter = null;
        } else if ("epoch_seconds".equals(this.format) || "epoch_millis".equals(this.format)) {
            this.pattern = pattern != null ? pattern : DEFAULT_NUMBER;
            this.formatter = null;
        } else {
            this.pattern = pattern;
            this.formatter = DateTimeFormatter.ofPattern(this.format);
        }
    }

    /** pattern 里是否声明了命名分组 ts。 */
    public static boolean hasNamedTsGroup(Pattern p) {
        return Pattern.compile("\\(\\?<ts>").matcher(p.pattern()).find();
    }

    @Override
    public String type() {
        return "timestamp";
    }

    @Override
    public LogEvent process(LogEvent event) {
        String text = EventUtil.get(event, field);
        if (text == null) {
            return event;
        }
        String candidate = text;
        if (pattern != null) {
            Matcher m = pattern.matcher(text);
            if (!m.find()) {
                return event;
            }
            String ts = null;
            if (hasNamedTsGroup(pattern)) {
                ts = m.group("ts");
            } else if (m.groupCount() >= 1) {
                ts = m.group(1);
            }
            candidate = ts != null ? ts : m.group();
        }
        Long millis = parse(candidate.trim());
        return millis == null ? event : EventUtil.withTimestamp(event, millis);
    }

    private Long parse(String text) {
        if (text.isEmpty()) {
            return null;
        }
        switch (format) {
            case "epoch_seconds":
                return parseEpoch(text, 1_000L);
            case "epoch_millis":
                return parseEpoch(text, 1L);
            case "iso8601":
                return parseIso(text);
            default:
                return parseFormatted(text);
        }
    }

    private static Long parseEpoch(String text, long multiplier) {
        try {
            return new BigDecimal(text).multiply(BigDecimal.valueOf(multiplier)).longValue();
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private Long parseIso(String text) {
        String normalized = text.indexOf(' ') > 0 ? text.replace(' ', 'T') : text;
        try {
            return Instant.parse(normalized).toEpochMilli();
        } catch (RuntimeException ignored) {
            // fallthrough
        }
        try {
            return OffsetDateTime.parse(normalized).toInstant().toEpochMilli();
        } catch (RuntimeException ignored) {
            // fallthrough
        }
        try {
            return LocalDateTime.parse(normalized).atZone(zone).toInstant().toEpochMilli();
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private Long parseFormatted(String text) {
        try {
            return ZonedDateTime.parse(text, formatter.withZone(zone)).toInstant().toEpochMilli();
        } catch (RuntimeException ignored) {
            // fallthrough
        }
        try {
            return OffsetDateTime.parse(text, formatter).toInstant().toEpochMilli();
        } catch (RuntimeException ignored) {
            // fallthrough
        }
        try {
            return LocalDateTime.parse(text, formatter).atZone(zone).toInstant().toEpochMilli();
        } catch (RuntimeException ignored) {
            // fallthrough
        }
        try {
            return LocalDate.parse(text, formatter).atStartOfDay(zone).toInstant().toEpochMilli();
        } catch (RuntimeException ignored) {
            return null;
        }
    }
}
