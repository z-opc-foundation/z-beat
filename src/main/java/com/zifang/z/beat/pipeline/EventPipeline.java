package com.zifang.z.beat.pipeline;

import java.util.ArrayList;
import java.util.List;

/**
 * 扇出管线：把一条事件投递给每个输出的独立 {@link OutputWorker}。
 *
 * <p>入队策略：先对每个输出做非阻塞 offer，健康输出的队列不会被慢输出的满队列拖住；
 * 再对确实已满的输出阻塞等待（背压），避免丢事件。</p>
 */
public final class EventPipeline {

    private final List<OutputWorker> workers;

    public EventPipeline(List<OutputWorker> workers) {
        this.workers = List.copyOf(workers);
    }

    public void start() {
        for (OutputWorker w : workers) {
            w.start();
        }
    }

    /** 停止所有输出线程：先停完再汇总（各自独立宽限期 + 盘存落盘）。 */
    public void stop() {
        for (OutputWorker w : workers) {
            w.stop();
        }
    }

    public List<OutputWorker> workers() {
        return workers;
    }

    public void accept(QueuedEvent event) throws InterruptedException {
        List<OutputWorker> blocked = null;
        List<QueuedEvent> blockedEvents = null;
        for (OutputWorker w : workers) {
            QueuedEvent target = event;
            if (!event.dropped && event.event != null && !w.matchesRoute(event.inputId, event.event)) {
                w.recordFiltered(1);
                if (event.checkpoint == null) {
                    // 路由排除且无位点（syslog/http 等）：不需要占位推进
                    continue;
                }
                // 路由排除但有位点：用占位事件推进该输出游标，否则它会卡住文件整体位点
                target = new QueuedEvent(event.event, event.checkpoint, true, event.inputId);
            }
            if (!w.tryAccept(target)) {
                if (blocked == null) {
                    blocked = new ArrayList<>();
                    blockedEvents = new ArrayList<>();
                }
                blocked.add(w);
                blockedEvents.add(target);
            }
        }
        if (blocked != null) {
            for (int i = 0; i < blocked.size(); i++) {
                blocked.get(i).accept(blockedEvents.get(i));
            }
        }
    }

    public int queueSize() {
        int total = 0;
        for (OutputWorker w : workers) {
            total += w.queueSize();
        }
        return total;
    }
}
