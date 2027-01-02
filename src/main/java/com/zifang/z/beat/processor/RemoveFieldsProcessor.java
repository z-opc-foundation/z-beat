package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.List;
import java.util.Map;

/** {@code remove_fields}：删除字段；名字命中的是事件固定属性则清空该属性。 */
public final class RemoveFieldsProcessor implements Processor {

    private final List<String> fields;

    public RemoveFieldsProcessor(List<String> fields) {
        this.fields = List.copyOf(fields);
    }

    @Override
    public String type() {
        return "remove_fields";
    }

    @Override
    public LogEvent process(LogEvent event) {
        Map<String, String> mutable = null;
        LogEvent current = event;
        for (String name : fields) {
            if (EventUtil.isAttribute(name)) {
                String empty = "message".equals(name) ? "" : null;
                current = EventUtil.withAttribute(current, name, empty);
            } else if (current.fields().containsKey(name)) {
                if (mutable == null) {
                    mutable = EventUtil.mutableFields(current);
                }
                mutable.remove(name);
            }
        }
        if (mutable != null) {
            current = EventUtil.withFields(current, mutable);
        }
        return current;
    }
}
