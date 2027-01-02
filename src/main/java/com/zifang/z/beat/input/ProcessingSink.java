package com.zifang.z.beat.input;

import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.pipeline.QueuedEvent;
import com.zifang.z.beat.processor.ProcessorChain;
import com.zifang.z.observer.core.model.LogEvent;

/**
 * 输入与管线之间的处理器链包装：命中丢弃时转成「占位事件」继续走管线，
 * 保证文件位点按序推进（被丢事件之后的 checkpoint 不会越过前一条尚未投递的事件）。
 */
public final class ProcessingSink implements FileLogInput.Sink {

    private final String inputId;
    private final ProcessorChain chain;
    private final BeatStats stats;
    private final FileLogInput.Sink downstream;

    public ProcessingSink(ProcessorChain chain, BeatStats stats, FileLogInput.Sink downstream) {
        this(null, chain, stats, downstream);
    }

    public ProcessingSink(String inputId, ProcessorChain chain, BeatStats stats,
                          FileLogInput.Sink downstream) {
        this.inputId = inputId;
        this.chain = chain == null ? ProcessorChain.EMPTY : chain;
        this.stats = stats;
        this.downstream = downstream;
    }

    private QueuedEvent tagged(QueuedEvent q) {
        if (inputId == null || inputId.equals(q.inputId)) {
            return q;
        }
        return new QueuedEvent(q.event, q.checkpoint, q.dropped, inputId);
    }

    @Override
    public void accept(QueuedEvent queued) throws InterruptedException {
        if (queued.dropped) {
            downstream.accept(tagged(queued));
            return;
        }
        if (inputId != null) {
            stats.input(inputId).recordReceived();
        }
        LogEvent out = chain.isEmpty() ? queued.event : chain.apply(queued.event, stats);
        if (out == null) {
            stats.addProcessorDropped();
            if (inputId != null) {
                stats.input(inputId).recordDropped();
            }
            if (queued.checkpoint == null) {
                return;
            }
            downstream.accept(new QueuedEvent(queued.event, queued.checkpoint, true, inputId));
            return;
        }
        if (out == queued.event) {
            downstream.accept(tagged(queued));
        } else {
            downstream.accept(new QueuedEvent(out, queued.checkpoint, false, inputId));
        }
    }
}
