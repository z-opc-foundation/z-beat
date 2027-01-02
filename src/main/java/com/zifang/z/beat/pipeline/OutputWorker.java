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
 * 单个输出的发送工作线程：独立队列 + 独立盘存 + 独立重试退避 + 独立位点游标。
 *
 * <p>多输出扇出时，一个输出挂掉/变慢只影响它自己的队列与盘存，不会拖住其它输出，
 * 也不会让健康输出重复收到重试批次（旧实现共享一条发送线程，任一输出失败整批重发）。</p>
 *
 * <p>成功语义不变：一批事件投递成功（或其中的占位事件随批到达）后才推进本输出的游标并落盘；
 * 输出失败时把未确认批次追加到本输出盘存目录，输出恢复后优先回放盘存。</p>
 */
public final class OutputWorker implements Runnable {

    private final String instanceId;
    private final String outputId;
    private final BeatConfig.Output output;
    private final OutputClient client;
    private final FileRegistry registry;
    private final BeatStats stats;
    private final BeatStats.OutputCounters counters;
    private final Spool spool;
    private final BlockingQueue<QueuedEvent> queue;
    private final long stopFlushTimeoutMs;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private volatile Thread worker;
    private volatile long stopDeadlineMillis = 0L;

    public OutputWorker(String instanceId, BeatConfig.Output output, OutputClient client,
                        FileRegistry registry, BeatStats stats, Spool spool,
                        int queueCapacity, long stopFlushTimeoutMs) {
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity 必须为正");
        }
        this.instanceId = instanceId;
        this.outputId = output.id;
        this.output = output;
        this.client = client;
        this.registry = registry;
        this.stats = stats;
        this.counters = stats.output(output.id);
        this.spool = spool;
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        this.stopFlushTimeoutMs = Math.max(0L, stopFlushTimeoutMs);
    }

    public String outputId() {
        return outputId;
    }

    public OutputClient client() {
        return client;
    }

    public BeatConfig.Output output() {
        return output;
    }

    /** 路由判定：输出配置了 inputs 白名单 / when 条件时，只有命中才投递。 */
    public boolean matchesRoute(String inputId, LogEvent event) {
        if (!output.inputIds.isEmpty()) {
            if (inputId == null || !output.inputIds.contains(inputId)) {
                return false;
            }
        }
        if (output.routeCondition != null && (event == null || !output.routeCondition.test(event))) {
            return false;
        }
        return true;
    }

    public void recordFiltered(long n) {
        counters.recordFiltered(n);
    }

    public int queueSize() {
        return queue.size();
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        Thread t = new Thread(this, "z-beat-output-" + outputId);
        t.setDaemon(true);
        worker = t;
        t.start();
    }

    /** 扇出入口：队列满时阻塞等待（背压）；停机阶段超时后丢弃并计数。 */
    public void accept(QueuedEvent event) throws InterruptedException {
        if (!running.get()) {
            if (!queue.offer(event, 200, TimeUnit.MILLISECONDS)) {
                counters.recordDropped(1);
            }
            return;
        }
        while (running.get()) {
            if (queue.offer(event, 100, TimeUnit.MILLISECONDS)) {
                counters.setQueueDepth(queue.size());
                return;
            }
        }
        if (!queue.offer(event, 200, TimeUnit.MILLISECONDS)) {
            counters.recordDropped(1);
        }
    }

    /** 非阻塞尝试入队（扇出时先喂所有未满输出，再回头阻塞在满的输出上）。 */
    public boolean tryAccept(QueuedEvent event) {
        boolean ok = queue.offer(event);
        if (ok) {
            counters.setQueueDepth(queue.size());
        }
        return ok;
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
        List<QueuedEvent> left = new ArrayList<>();
        queue.drainTo(left);
        if (!left.isEmpty()) {
            if (spool != null && spool.append(left, estimateBatchBytes(left))) {
                counters.recordSpooled(left.size());
                counters.recordSpoolBatch();
                refreshSpoolPending();
            } else {
                counters.recordDropped(left.size());
            }
        }
        counters.setQueueDepth(0);
        refreshSpoolPending();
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
                    refreshSpoolPending(pending);
                    if (!pending.isEmpty()) {
                        long now = System.currentTimeMillis();
                        if (now >= nextRetryAt) {
                            Path head = pending.get(0);
                            List<QueuedEvent> events;
                            try {
                                events = spool.read(head);
                            } catch (IOException | RuntimeException e) {
                                // 损坏的盘存文件直接移除，避免卡死后续批次
                                System.err.println("[z-beat] 输出 " + outputId + " 盘存批次读取失败，丢弃 "
                                        + head.getFileName() + ": " + e.getMessage());
                                spool.remove(head);
                                continue;
                            }
                            List<QueuedEvent> deliverable = filterDeliverable(events);
                            IOException err = trySendOnce(deliverable);
                            if (err == null) {
                                finishDelivered(deliverable);
                                spool.remove(head);
                                counters.recordReplayedBatch();
                                backoff = output.retryBackoffMs;
                                nextRetryAt = 0L;
                                refreshSpoolPending();
                                continue;
                            }
                            counters.recordSendFailure(err);
                            counters.recordRetry();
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
                            counters.setQueueDepth(queue.size());
                            if (spool.append(batch, estimateBatchBytes(batch))) {
                                counters.recordSpooled(batch.size());
                                counters.recordSpoolBatch();
                                refreshSpoolPending();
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
                counters.setQueueDepth(queue.size());

                List<QueuedEvent> deliverable = filterDeliverable(batch);
                IOException err = trySendOnce(deliverable);
                if (err == null) {
                    finishDelivered(deliverable);
                    backoff = output.retryBackoffMs;
                    continue;
                }
                if (isOversized(err) && deliverable.size() == 1 && !deliverable.get(0).dropped) {
                    // 单条超大事件确定性失败：推进位点并计数，避免无限重读
                    counters.recordSendFailure(err);
                    counters.recordDropped(1);
                    applyCheckpoints(deliverable);
                    continue;
                }
                counters.recordSendFailure(err);
                if (spool != null && spool.append(batch, estimateBatchBytes(batch))) {
                    counters.recordSpooled(batch.size());
                    counters.recordSpoolBatch();
                    counters.recordRetry();
                    nextRetryAt = System.currentTimeMillis() + backoff;
                    refreshSpoolPending();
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
                    err = trySendOnce(deliverable);
                    if (err == null) {
                        finishDelivered(deliverable);
                        delivered = true;
                        backoff = output.retryBackoffMs;
                    } else if (isOversized(err) && deliverable.size() == 1 && !deliverable.get(0).dropped) {
                        counters.recordSendFailure(err);
                        counters.recordDropped(1);
                        applyCheckpoints(deliverable);
                        delivered = true;
                    } else {
                        counters.recordSendFailure(err);
                        counters.recordRetry();
                        backoff = Math.min(output.maxRetryBackoffMs, backoff * 2L);
                    }
                }
                if (!delivered) {
                    if (spool != null && spool.append(batch, estimateBatchBytes(batch))) {
                        counters.recordSpooled(batch.size());
                        counters.recordSpoolBatch();
                        refreshSpoolPending();
                    } else {
                        counters.recordDropped(batch.size());
                    }
                    if (!running.get()) break;
                }
            }
        } catch (RuntimeException e) {
            counters.recordSendFailure(e);
        } finally {
            counters.setQueueDepth(0);
            refreshSpoolPending();
        }
    }

    /** 过滤出真正需要本输出处理的批次：跳过本输出已确认过的位点；处理器丢弃的占位事件保留（只用于推位点）。 */
    private List<QueuedEvent> filterDeliverable(List<QueuedEvent> raw) {
        List<QueuedEvent> out = new ArrayList<>(raw.size());
        for (QueuedEvent q : raw) {
            if (!q.dropped && q.checkpoint != null
                    && registry.isAcked(outputId, q.checkpoint.path, q.checkpoint.fileKey, q.checkpoint.offset)) {
                counters.recordSkipped(1);
                continue;
            }
            out.add(q);
        }
        return out;
    }

    private void finishDelivered(List<QueuedEvent> deliverable) {
        applyCheckpoints(deliverable);
        long sent = 0L;
        for (QueuedEvent q : deliverable) {
            if (!q.dropped) {
                sent++;
            }
        }
        if (sent > 0) {
            counters.recordSent(sent);
        }
    }

    /** 返回 null 表示这批全部投递成功（或无需发送）。 */
    private IOException trySendOnce(List<QueuedEvent> deliverable) {
        List<LogEvent> events = new ArrayList<>(deliverable.size());
        for (QueuedEvent q : deliverable) {
            if (!q.dropped && q.event != null) {
                events.add(q.event);
            }
        }
        if (events.isEmpty()) {
            return null;
        }
        LogBatch logBatch = LogBatch.of(instanceId, events);
        try {
            client.sendLogs(logBatch);
            return null;
        } catch (IOException e) {
            return e;
        } catch (RuntimeException e) {
            return new IOException(client.name() + " 发送异常: " + e.getMessage(), e);
        }
    }

    private static boolean isOversized(IOException e) {
        return e.getMessage() != null && e.getMessage().contains("超过上限");
    }

    private void applyCheckpoints(List<QueuedEvent> batch) {
        boolean hasCheckpoint = false;
        for (QueuedEvent q : batch) {
            if (q.checkpoint != null) {
                registry.apply(outputId, q.checkpoint.path, q.checkpoint.fileKey, q.checkpoint.offset);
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

    private void refreshSpoolPending() {
        if (spool == null) {
            counters.setSpoolPending(0L, 0L);
            return;
        }
        List<Path> pending = spool.pendingFiles();
        counters.setSpoolPending(pending.size(), spool.pendingBytes(pending));
    }

    private void refreshSpoolPending(List<Path> pending) {
        counters.setSpoolPending(pending.size(), spool.pendingBytes(pending));
    }

    private static int estimateBatchBytes(List<QueuedEvent> batch) {
        long total = 0L;
        for (QueuedEvent q : batch) {
            total += estimateBytes(q.event);
        }
        return (int) Math.min(FrameHeader.MAX_BODY_LENGTH, total);
    }

    private static int estimateBytes(LogEvent event) {
        if (event == null) {
            return 128;
        }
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
