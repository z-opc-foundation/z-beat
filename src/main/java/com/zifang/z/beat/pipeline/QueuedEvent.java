package com.zifang.z.beat.pipeline;

import com.zifang.z.observer.core.model.LogEvent;
import com.zifang.z.beat.registry.Checkpoint;

/**
 * 队列中的事件 + 它的文件位点（只有批次发送成功后位点才被确认）。
 *
 * <p>{@code dropped=true} 是「已被处理器丢弃」的占位事件：不投递给输出，
 * 但位点仍随队列按序推进，防止先确认后一条把前一条未发送的事件跨过去。</p>
 */
public final class QueuedEvent {

    public final LogEvent event;
    public final Checkpoint checkpoint;
    public final boolean dropped;
    /** 来源输入 id（由 ProcessingSink 注入，用于输出路由；旧直接构造时可为 null）。 */
    public final String inputId;

    public QueuedEvent(LogEvent event, Checkpoint checkpoint) {
        this(event, checkpoint, false, null);
    }

    public QueuedEvent(LogEvent event, Checkpoint checkpoint, boolean dropped) {
        this(event, checkpoint, dropped, null);
    }

    public QueuedEvent(LogEvent event, Checkpoint checkpoint, boolean dropped, String inputId) {
        this.event = event;
        this.checkpoint = checkpoint;
        this.dropped = dropped;
        this.inputId = inputId;
    }
}
