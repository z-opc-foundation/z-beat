package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.List;
import java.util.regex.Pattern;

/**
 * 行过滤：{@code include_lines} 只保留 message 命中任一正则的事件；
 * {@code exclude_lines} 丢弃 message 命中任一正则的事件。
 */
public final class LineFilterProcessor implements Processor {

    private final String type;
    private final boolean include;
    private final List<Pattern> patterns;

    public LineFilterProcessor(String type, boolean include, List<Pattern> patterns) {
        this.type = type;
        this.include = include;
        this.patterns = List.copyOf(patterns);
    }

    @Override
    public String type() {
        return type;
    }

    @Override
    public LogEvent process(LogEvent event) {
        String message = event.message() == null ? "" : event.message();
        boolean matched = false;
        for (Pattern p : patterns) {
            if (p.matcher(message).find()) {
                matched = true;
                break;
            }
        }
        if (include) {
            return matched ? event : null;
        }
        return matched ? null : event;
    }
}
