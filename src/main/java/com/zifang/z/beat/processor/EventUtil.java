package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 日志事件字段/属性的统一读写口。
 *
 * <p>处理器配置里用同一个字段名可以寻址事件的两类位置：固定属性
 * （message / level / logger / thread / traceId / spanId）与扩展 fields。
 * 属性优先，未命中再查 fields，避免每个处理器各写一套分支。</p>
 */
public final class EventUtil {

    private EventUtil() {
    }

    /** 读取逻辑字段：先看事件固定属性，再看 fields。不存在返回 null。 */
    public static String get(LogEvent event, String name) {
        if (event == null || name == null) {
            return null;
        }
        switch (name) {
            case "message":
                return event.message();
            case "level":
                return event.level();
            case "logger":
                return event.logger();
            case "thread":
                return event.thread();
            case "traceId":
                return event.traceId();
            case "spanId":
                return event.spanId();
            default:
                return event.fields().get(name);
        }
    }

    public static boolean isAttribute(String name) {
        return "message".equals(name) || "level".equals(name) || "logger".equals(name)
                || "thread".equals(name) || "traceId".equals(name) || "spanId".equals(name);
    }

    /** 以原事件为底复制一份可修改的 fields。 */
    public static Map<String, String> mutableFields(LogEvent event) {
        return new LinkedHashMap<>(event.fields());
    }

    public static LogEvent withFields(LogEvent event, Map<String, String> fields) {
        return copy(event).fields(new LinkedHashMap<>(fields)).build();
    }

    public static LogEvent withField(LogEvent event, String key, String value) {
        Map<String, String> fields = mutableFields(event);
        fields.put(key, value);
        return withFields(event, fields);
    }

    /** 修改固定属性；name 必须是 message/level/logger/thread/traceId/spanId 之一。 */
    public static LogEvent withAttribute(LogEvent event, String name, String value) {
        LogEvent.Builder b = copy(event);
        switch (name) {
            case "message":
                b.message(value == null ? "" : value);
                break;
            case "level":
                b.level(value);
                break;
            case "logger":
                b.logger(value);
                break;
            case "thread":
                b.thread(value);
                break;
            case "traceId":
                b.traceId(value);
                break;
            case "spanId":
                b.spanId(value);
                break;
            default:
                throw new IllegalArgumentException("不是事件属性: " + name);
        }
        return b.build();
    }

    public static LogEvent withTimestamp(LogEvent event, long timestampMillis) {
        return copy(event).timestampMillis(timestampMillis).build();
    }

    public static LogEvent.Builder copy(LogEvent e) {
        return LogEvent.builder()
                .timestampMillis(e.timestampMillis())
                .level(e.level())
                .logger(e.logger())
                .thread(e.thread())
                .message(e.message())
                .traceId(e.traceId())
                .spanId(e.spanId())
                .throwable(e.throwable())
                .fields(e.fields());
    }
}
