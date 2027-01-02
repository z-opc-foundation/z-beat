package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

/** {@code drop_event}：命中 when 条件的事件直接丢弃。 */
public final class DropEventProcessor implements Processor {

    private final Conditions.Condition when;

    public DropEventProcessor(Conditions.Condition when) {
        this.when = when;
    }

    @Override
    public String type() {
        return "drop_event";
    }

    @Override
    public LogEvent process(LogEvent event) {
        return when.test(event) ? null : event;
    }
}
