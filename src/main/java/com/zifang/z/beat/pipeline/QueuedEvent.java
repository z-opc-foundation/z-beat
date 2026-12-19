package com.zifang.z.beat.pipeline;

import com.zifang.z.observer.core.model.LogEvent;
import com.zifang.z.beat.registry.Checkpoint;

/** 队列中的事件 + 它的文件位点（只有批次发送成功后位点才被确认）。 */
public final class QueuedEvent {

    public final LogEvent event;
    public final Checkpoint checkpoint;

    public QueuedEvent(LogEvent event, Checkpoint checkpoint) {
        this.event = event;
        this.checkpoint = checkpoint;
    }
}
