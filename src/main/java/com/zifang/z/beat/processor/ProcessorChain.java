package com.zifang.z.beat.processor;

import com.zifang.z.beat.BeatStats;
import com.zifang.z.observer.core.model.LogEvent;

import java.util.Collections;
import java.util.List;

/** 一条输入绑定的有序处理器链：按声明顺序执行，任一处理器返回 null 即丢弃。 */
public final class ProcessorChain {

    public static final ProcessorChain EMPTY = new ProcessorChain(Collections.emptyList());

    private final List<Processor> processors;

    public ProcessorChain(List<Processor> processors) {
        this.processors = processors == null ? Collections.emptyList() : List.copyOf(processors);
    }

    public boolean isEmpty() {
        return processors.isEmpty();
    }

    public int size() {
        return processors.size();
    }

    public List<Processor> processors() {
        return processors;
    }

    /**
     * 返回处理后的事件；返回 null 表示被丢弃。
     * 单个处理器抛运行时异常（如正则回溯异常）只计错并保留当前事件，不拖垮输入线程。
     */
    public LogEvent apply(LogEvent event, BeatStats stats) {
        LogEvent current = event;
        for (Processor p : processors) {
            try {
                current = p.process(current);
            } catch (RuntimeException e) {
                if (stats != null) {
                    stats.addProcessorError();
                }
                continue;
            }
            if (current == null) {
                return null;
            }
        }
        return current;
    }
}
