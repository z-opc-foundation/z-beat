package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * {@code level}：从字段/文本里识别日志级别并归一化为 TRACE/DEBUG/INFO/WARN/ERROR/FATAL。
 *
 * <p>配置：{@code field}（默认 level，也可指向 message 等任意文本字段）、
 * 可选 {@code pattern}（正则；取命名分组 level，否则第 1 个分组，否则整段匹配）。
 * 常见别名（WARNING→WARN、ERR/SEVERE→ERROR、CRITICAL/PANIC→FATAL 等）自动收敛。</p>
 */
public final class LevelProcessor implements Processor {

    private final String field;
    private final Pattern pattern;
    private final boolean namedGroup;

    public LevelProcessor(String field, Pattern pattern) {
        this.field = field;
        this.pattern = pattern;
        this.namedGroup = pattern != null
                && Pattern.compile("\\(\\?<level>").matcher(pattern.pattern()).find();
    }

    /** pattern 里是否声明了命名分组 level。 */
    public static boolean hasNamedLevelGroup(Pattern p) {
        return p != null && Pattern.compile("\\(\\?<level>").matcher(p.pattern()).find();
    }

    @Override
    public String type() {
        return "level";
    }

    @Override
    public LogEvent process(LogEvent event) {
        String raw = EventUtil.get(event, field);
        if (raw == null) {
            return event;
        }
        String candidate;
        if (pattern != null) {
            Matcher m = pattern.matcher(raw);
            if (!m.find()) {
                return event;
            }
            if (namedGroup) {
                candidate = m.group("level");
            } else if (m.groupCount() >= 1) {
                candidate = m.group(1);
            } else {
                candidate = m.group();
            }
        } else {
            candidate = raw;
        }
        String normalized = normalize(candidate);
        if (normalized == null || normalized.equals(event.level())) {
            return event;
        }
        return EventUtil.withAttribute(event, "level", normalized);
    }

    /** 级别归一化；空白返回 null。 */
    public static String normalize(String raw) {
        if (raw == null) {
            return null;
        }
        String v = raw.trim().toUpperCase(Locale.ROOT);
        if (v.isEmpty()) {
            return null;
        }
        switch (v) {
            case "WARNING":
            case "WARN":
                return "WARN";
            case "ERR":
            case "ERROR":
            case "SEVERE":
                return "ERROR";
            case "CRITICAL":
            case "PANIC":
            case "EMERG":
            case "EMERGENCY":
            case "ALERT":
            case "FATAL":
                return "FATAL";
            case "TRACE":
            case "VERBOSE":
                return "TRACE";
            case "DEBUG":
            case "FINE":
                return "DEBUG";
            case "INFO":
            case "INFORMATION":
            case "NOTICE":
                return "INFO";
            default:
                return v;
        }
    }
}
