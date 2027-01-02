package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** {@code add_fields}：静态补充/覆盖字段（已存在则覆盖）。 */
public final class AddFieldsProcessor implements Processor {

    private final Map<String, String> fields;

    public AddFieldsProcessor(Map<String, String> fields) {
        this.fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
    }

    @Override
    public String type() {
        return "add_fields";
    }

    @Override
    public LogEvent process(LogEvent event) {
        if (fields.isEmpty()) {
            return event;
        }
        Map<String, String> merged = EventUtil.mutableFields(event);
        merged.putAll(fields);
        return EventUtil.withFields(event, merged);
    }
}
