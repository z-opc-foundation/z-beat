package com.zifang.z.beat.pipeline;

import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.output.CollectorClient;
import com.zifang.z.beat.registry.FileRegistry;
import com.zifang.z.observer.core.model.LogBatch;
import com.zifang.z.observer.core.model.LogEvent;
import com.zifang.z.observer.core.protocol.FrameHeader;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 事件管线：有界队列 + 单发送线程 + 成功才推进位点。
 *
 * <p>队列满时采集侧阻塞（背压，不静默丢数据）；发送失败按指数退避重试同一批，
 * 直到成功或停机宽限期耗尽。成功一批才把对应文件位点写进 registry。</p>
 */
public final class EventPipeline implements Runnable {

    private final String instanceId;
    private final BeatConfig.Output output;
    private final FileRegistry registry;
    private final BeatStats stats;
    private final CollectorClient client;
    private final BlockingQueue<QueuedEvent> queue;
    private final long stopFlushTimeoutMs;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private volatile Thread worker;
    private volatile long stopDeadlineMillis = 0L;

    public EventPipeline(String instanceId, BeatConfig.Output output, FileRegistry registry,
                         BeatStats stats, CollectorClient client) {
        this(instanceId, output, registry, stats, client, 8192, 5000L);
    }

    public EventPipeline(String instanceId, BeatConfig.Output output, FileRegistry registry,
                         BeatStats stats, CollectorClient client, int queueCapacity,
                         long stopFlushTimeoutMs) {
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity 必须为正");
        }
        this.instanceId = instanceId;
        this.output = output;
        this.registry = registry;
        this.stats = stats;
        this.client = client;
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        this.stopFlushTimeoutMs = Math.max(0L, stopFlushTimeoutMs);
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        Thread t = new Thread(this, "z-beat-sender");
        t.setDaemon(true);
        worker = t;
        t.start();
    }

    /** 采集侧入口：队列满时阻塞等待（背压）；停机阶段超时后丢弃并计数。 */
    public void accept(QueuedEvent event) throws InterruptedException {
        if (!running.get()) {
            if (!queue.offer(event, 200, TimeUnit.MILLISECONDS)) {
                stats.addDroppedEvents(1);
            }
            return;
        }
        while (running.get()) {
            if (queue.offer(event, 100, TimeUnit.MILLISECONDS)) {
                stats.setQueueDepth(queue.size());
                return;
            }
        }
        if (!queue.offer(event, 200, TimeUnit.MILLISECONDS)) {
            stats.addDroppedEvents(1);
        }
    }

    /** 停止发送线程：给它一个宽限期把队列冲完，超时则放弃未发送事件（位点未推进，重启重读）。 */
    public void stop() {
        stopDeadlineMillis = System.currentTimeMillis() + stopFlushTimeoutMs;
        running.set(false);
        Thread t = worker;
        if (t != null) {
            t.interrupt();
            try {
                t.join(stopFlushTimeoutMs + 2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            worker = null;
        }
        int left = queue.size();
        if (left > 0) {
            stats.addDroppedEvents(left);
            queue.clear();
        }
    }

    public int queueSize() {
        return queue.size();
    }

    @Override
    public void run() {
        QueuedEvent carry = null;
        long backoff = output.retryBackoffMs;
        try {
            while (true) {
                if (!running.get() && queue.isEmpty()) {
                    break;
                }
                List<QueuedEvent> batch = new ArrayList<>();
                int budget = output.maxBatchBytes;
                int approxBytes = 0;
                QueuedEvent first = carry;
                carry = null;
                if (first == null) {
                    try {
                        first = queue.poll(output.flushIntervalMs, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException e) {
                        if (!running.get()) {
                            // 停机信号： interrupt 叫醒等待，继续把队列冲完（受 deadline 限制）
                            if (System.currentTimeMillis() >= stopDeadlineMillis) break;
                            continue;
                        }
                        continue;
                    }
                }
                if (first == null) {
                    if (!running.get()) break;
                    continue;
                }
                batch.add(first);
                approxBytes += estimateBytes(first.event);
                QueuedEvent next;
                while (batch.size() < output.batchSize) {
                    next = queue.poll();
                    if (next == null) break;
                    int sz = estimateBytes(next.event);
                    if (approxBytes + sz > budget && approxBytes > 0) {
                        carry = next;
                        break;
                    }
                    batch.add(next);
                    approxBytes += sz;
                }
                stats.setQueueDepth(queue.size());

                if (!sendWithRetry(batch, backoff)) {
                    // 停机宽限期耗尽：未发送批次丢弃（位点未推进），退出
                    stats.addDroppedEvents(batch.size());
                    break;
                }
                backoff = output.retryBackoffMs;
            }
        } catch (RuntimeException e) {
            stats.addSendFailure(e);
        } finally {
            stats.setQueueDepth(queue.size());
            stats.setQueueDepth(0);
        }
    }

    private boolean sendWithRetry(List<QueuedEvent> batch, long initialBackoff) {
        long backoff = initialBackoff;
        List<LogEvent> events = new ArrayList<>(batch.size());
        for (QueuedEvent q : batch) {
            events.add(q.event);
        }
        LogBatch logBatch = LogBatch.of(instanceId, events);
        while (true) {
            try {
                client.sendLogs(logBatch);
                applyCheckpoints(batch);
                stats.addSentEvents(batch.size());
                stats.addSentBatch();
                return true;
            } catch (IOException e) {
                if (e.getMessage() != null && e.getMessage().contains("超过上限")) {
                    // 单条超大事件确定性失败，重试无意义：丢弃并明确计数
                    if (batch.size() == 1) {
                        stats.addDroppedEvents(1);
                        stats.addSendFailure(e);
                        return true;
                    }
                }
                stats.addSendFailure(e);
                if (!running.get() && System.currentTimeMillis() >= stopDeadlineMillis) {
                    return false;
                }
                stats.addRetry();
                long sleep = backoff;
                if (!running.get()) {
                    long remaining = stopDeadlineMillis - System.currentTimeMillis();
                    if (remaining <= 0) return false;
                    sleep = Math.min(sleep, remaining);
                }
                try {
                    Thread.sleep(Math.max(10L, sleep));
                } catch (InterruptedException ie) {
                    if (!running.get()) {
                        // 停机打断退避：立刻再试一次，失败会走 deadline 判定
                        continue;
                    }
                }
                backoff = Math.min(output.maxRetryBackoffMs, backoff * 2L);
            }
        }
    }

    private void applyCheckpoints(List<QueuedEvent> batch) {
        for (QueuedEvent q : batch) {
            if (q.checkpoint != null) {
                registry.apply(q.checkpoint.path, q.checkpoint.fileKey, q.checkpoint.offset);
            }
        }
        try {
            registry.save();
            stats.addRegistrySave();
        } catch (IOException e) {
            System.err.println("[z-beat] 位点落盘失败（内存位点已推进）: " + e.getMessage());
        }
    }

    private static int estimateBytes(LogEvent event) {
        int size = 128;
        if (event.message() != null) {
            size += event.message().getBytes(StandardCharsets.UTF_8).length;
        }
        if (event.fields() != null) {
            for (java.util.Map.Entry<String, String> e : event.fields().entrySet()) {
                size += String.valueOf(e.getKey()).getBytes(StandardCharsets.UTF_8).length;
                size += String.valueOf(e.getValue()).getBytes(StandardCharsets.UTF_8).length;
                size += 12;
            }
        }
        // 粗略预留 JSON 转义膨胀余量
        return Math.min(FrameHeader.MAX_BODY_LENGTH, size + size / 4 + 64);
    }
}
