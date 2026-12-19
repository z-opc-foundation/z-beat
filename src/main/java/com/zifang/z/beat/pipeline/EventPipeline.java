package com.zifang.z.beat.pipeline;

import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.output.OutputClient;
import com.zifang.z.beat.registry.FileRegistry;
import com.zifang.z.observer.core.model.LogBatch;
import com.zifang.z.observer.core.model.LogEvent;
import com.zifang.z.observer.core.protocol.FrameHeader;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 事件管线：有界队列 + 单发送线程 + 多输出扇出 + 磁盘盘存 + 成功才推进位点。
 *
 * <p>输出可用时按批次投递；投递失败且启用了盘存时把未确认批次落盘并继续吃新事件，
 * 盘存满后回到队列背压；盘存批次重放成功后才推进对应位点并删除盘存文件。
 * 盘存关闭/满时退化为原语义：指数退避重试直到成功或停机宽限期耗尽。</p>
 */
public final class EventPipeline implements Runnable {

    private final String instanceId;
    private final BeatConfig.Output output;
    private final FileRegistry registry;
    private final BeatStats stats;
    private final List<OutputClient> outputs;
    private final Spool spool;
    private final BlockingQueue<QueuedEvent> queue;
    private final long stopFlushTimeoutMs;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private volatile Thread worker;
    private volatile long stopDeadlineMillis = 0L;

    public EventPipeline(String instanceId, BeatConfig.Output output, FileRegistry registry,
                         BeatStats stats, OutputClient client) {
        this(instanceId, output, registry, stats, List.of(client), null, 8192, 5000L);
    }

    public EventPipeline(String instanceId, BeatConfig.Output output, FileRegistry registry,
                         BeatStats stats, List<OutputClient> outputs, Spool spool,
                         int queueCapacity, long stopFlushTimeoutMs) {
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity 必须为正");
        }
        if (outputs == null || outputs.isEmpty()) {
            throw new IllegalArgumentException("outputs 不能为空");
        }
        this.instanceId = instanceId;
        this.output = output;
        this.registry = registry;
        this.stats = stats;
        this.outputs = new ArrayList<>(outputs);
        this.spool = spool;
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

    /** 停止发送线程：宽限期内冲队列；启用了盘存则把未发出的批次落盘留给重启重放。 */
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
        // 宽限期后仍留在队列里的批次：有盘存就落盘，否则计数丢弃
        List<QueuedEvent> left = new ArrayList<>();
        queue.drainTo(left);
        if (!left.isEmpty()) {
            if (spool != null && spool.append(left, estimateBatchBytes(left))) {
                stats.addSpooled(left.size());
                stats.addSpoolBatch();
                stats.setSpoolPending(spool.pendingCount());
            } else {
                stats.addDroppedEvents(left.size());
            }
        }
        stats.setQueueDepth(0);
        if (spool != null) {
            stats.setSpoolPending(spool.pendingCount());
        }
    }

    public int queueSize() {
        return queue.size();
    }

    @Override
    public void run() {
        QueuedEvent carry = null;
        long backoff = output.retryBackoffMs;
        long nextRetryAt = 0L;
        try {
            while (true) {
                if (!running.get() && queue.isEmpty()) {
                    break;
                }
                if (spool != null) {
                    List<Path> pending = spool.pendingFiles();
                    stats.setSpoolPending(pending.size());
                    if (!pending.isEmpty()) {
                        long now = System.currentTimeMillis();
                        if (now >= nextRetryAt) {
                            Path head = pending.get(0);
                            List<QueuedEvent> events;
                            try {
                                events = spool.read(head);
                            } catch (IOException | RuntimeException e) {
                                // 损坏的盘存文件直接移除，避免卡死后续批次
                                System.err.println("[z-beat] 盘存批次读取失败，丢弃 " + head.getFileName()
                                        + ": " + e.getMessage());
                                spool.remove(head);
                                continue;
                            }
                            IOException err = trySendOnce(events);
                            if (err == null) {
                                finishDelivered(events);
                                spool.remove(head);
                                stats.addReplayedBatch();
                                backoff = output.retryBackoffMs;
                                nextRetryAt = 0L;
                                stats.setSpoolPending(spool.pendingCount());
                                continue;
                            }
                            stats.addSendFailure(err);
                            stats.addRetry();
                            nextRetryAt = System.currentTimeMillis() + backoff;
                            backoff = Math.min(output.maxRetryBackoffMs, backoff * 2L);
                        }
                        // 输出不可用/等待重试期间，把新事件继续搬进盘存，不阻塞采集
                        QueuedEvent q = queue.poll();
                        if (q != null) {
                            List<QueuedEvent> batch = new ArrayList<>();
                            batch.add(q);
                            QueuedEvent next;
                            while (batch.size() < output.batchSize && (next = queue.poll()) != null) {
                                batch.add(next);
                            }
                            stats.setQueueDepth(queue.size());
                            if (spool.append(batch, estimateBatchBytes(batch))) {
                                stats.addSpooled(batch.size());
                                stats.addSpoolBatch();
                                stats.setSpoolPending(spool.pendingCount());
                                continue;
                            }
                            // 盘存满：等待下一次重试时机（背压）
                        }
                        long wait = Math.max(10L, Math.min(100L, nextRetryAt - System.currentTimeMillis()));
                        if (!running.get() && queue.isEmpty()) {
                            break;
                        }
                        try {
                            Thread.sleep(wait);
                        } catch (InterruptedException ie) {
                            // stop() 会设置 running=false，回到循环顶部判断
                        }
                        continue;
                    }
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

                IOException err = trySendOnce(batch);
                if (err == null) {
                    finishDelivered(batch);
                    backoff = output.retryBackoffMs;
                    continue;
                }
                if (isOversized(err) && batch.size() == 1) {
                    // 单条超大事件确定性失败：推进位点并计数，避免无限重读
                    stats.addSendFailure(err);
                    stats.addDroppedEvents(1);
                    applyCheckpoints(batch);
                    continue;
                }
                stats.addSendFailure(err);
                if (spool != null && spool.append(batch, estimateBatchBytes(batch))) {
                    stats.addSpooled(batch.size());
                    stats.addSpoolBatch();
                    stats.addRetry();
                    nextRetryAt = System.currentTimeMillis() + backoff;
                    stats.setSpoolPending(spool.pendingCount());
                    continue;
                }
                // 无盘存或盘存已满：指数退避重试直到成功或停机宽限期耗尽
                backoff = output.retryBackoffMs;
                boolean delivered = false;
                while (!delivered) {
                    if (!running.get() && System.currentTimeMillis() >= stopDeadlineMillis) {
                        break;
                    }
                    long sleep = backoff;
                    if (!running.get()) {
                        long remaining = stopDeadlineMillis - System.currentTimeMillis();
                        if (remaining <= 0) break;
                        sleep = Math.min(sleep, remaining);
                    }
                    try {
                        Thread.sleep(Math.max(10L, sleep));
                    } catch (InterruptedException ie) {
                        if (!running.get()) {
                            continue;
                        }
                    }
                    err = trySendOnce(batch);
                    if (err == null) {
                        finishDelivered(batch);
                        delivered = true;
                        backoff = output.retryBackoffMs;
                    } else if (isOversized(err) && batch.size() == 1) {
                        stats.addSendFailure(err);
                        stats.addDroppedEvents(1);
                        applyCheckpoints(batch);
                        delivered = true;
                    } else {
                        stats.addSendFailure(err);
                        stats.addRetry();
                        backoff = Math.min(output.maxRetryBackoffMs, backoff * 2L);
                    }
                }
                if (!delivered) {
                    if (spool != null && spool.append(batch, estimateBatchBytes(batch))) {
                        stats.addSpooled(batch.size());
                        stats.addSpoolBatch();
                        stats.setSpoolPending(spool.pendingCount());
                    } else {
                        stats.addDroppedEvents(batch.size());
                    }
                    if (!running.get()) break;
                }
            }
        } catch (RuntimeException e) {
            stats.addSendFailure(e);
        } finally {
            stats.setQueueDepth(0);
            if (spool != null) {
                stats.setSpoolPending(spool.pendingCount());
            }
        }
    }

    private void finishDelivered(List<QueuedEvent> batch) {
        applyCheckpoints(batch);
        stats.addSentEvents(batch.size());
        stats.addSentBatch();
    }

    private IOException trySendOnce(List<QueuedEvent> batch) {
        List<LogEvent> events = new ArrayList<>(batch.size());
        for (QueuedEvent q : batch) {
            events.add(q.event);
        }
        LogBatch logBatch = LogBatch.of(instanceId, events);
        for (OutputClient out : outputs) {
            try {
                out.sendLogs(logBatch);
            } catch (IOException e) {
                return e;
            } catch (RuntimeException e) {
                return new IOException(out.name() + " 发送异常: " + e.getMessage(), e);
            }
        }
        return null;
    }

    private static boolean isOversized(IOException e) {
        return e.getMessage() != null && e.getMessage().contains("超过上限");
    }

    private void applyCheckpoints(List<QueuedEvent> batch) {
        boolean hasCheckpoint = false;
        for (QueuedEvent q : batch) {
            if (q.checkpoint != null) {
                registry.apply(q.checkpoint.path, q.checkpoint.fileKey, q.checkpoint.offset);
                hasCheckpoint = true;
            }
        }
        if (!hasCheckpoint) {
            return;
        }
        try {
            registry.save();
            stats.addRegistrySave();
        } catch (IOException e) {
            System.err.println("[z-beat] 位点落盘失败（内存位点已推进）: " + e.getMessage());
        }
    }

    private static int estimateBatchBytes(List<QueuedEvent> batch) {
        long total = 0L;
        for (QueuedEvent q : batch) {
            total += estimateBytes(q.event);
        }
        return (int) Math.min(FrameHeader.MAX_BODY_LENGTH, total);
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
