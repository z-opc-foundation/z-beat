package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.LinkedHashMap;
import java.util.Map;

/** {@code rename_fields}：把旧字段名改成新字段名（目标已存在则覆盖，旧键删除）。 */
public final class RenameFieldsProcessor implements Processor {

    private final Map<String, String> mappings;

    public RenameFieldsProcessor(Map<String, String> mappings) {
        this.mappings = new LinkedHashMap<>(mappings);
    }

    @Override
    public String type() {
        return "rename_fields";
    }

    @Override
    public LogEvent process(LogEvent event) {
        if (mappings.isEmpty()) {
            return event;
        }
        Map<String, String> fields = new LinkedHashMap<>(event.fields());
        boolean changed = false;
        for (Map.Entry<String, String> e : mappings.entrySet()) {
            String oldName = e.getKey();
            String newName = e.getValue();
            if (oldName.equals(newName)) {
                continue;
            }
            if (fields.containsKey(oldName)) {
                String value = fields.remove(oldName);
                // 同时有链式改名（a->b, b->c）时按声明顺序生效：上面的 remove 已拿到原值
                fields.put(newName, value);
                changed = true;
            }
        }
        return changed ? EventUtil.withFields(event, fields) : event;
    }
}
