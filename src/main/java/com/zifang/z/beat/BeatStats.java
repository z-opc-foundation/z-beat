package com.zifang.z.beat;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * z-beat 运行期计数：全局计数 + 每个输出独立计数。
 *
 * <p>旧的单输出聚合 getter（sentEvents/sendFailures/spoolBatches/...）保留，含义为所有输出的合计，
 * 因此 /stats 旧字段与既有测试断言无需改动；/stats 另带 {@code outputs} 分输出明细。</p>
 */
public final class BeatStats {

    private final long startTimeMillis = System.currentTimeMillis();

    private final AtomicLong readEvents = new AtomicLong();
    private final AtomicLong pipelineDropped = new AtomicLong();
    private final AtomicLong jsonParseFailures = new AtomicLong();
    private final AtomicLong activeFiles = new AtomicLong();
    private final AtomicLong registrySaves = new AtomicLong();
    private final AtomicLong processorDropped = new AtomicLong();
    private final AtomicLong processorErrors = new AtomicLong();

    private final ConcurrentHashMap<String, OutputCounters> outputs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, InputCounters> inputs = new ConcurrentHashMap<>();

    private volatile String lastError = "";

    public long startTimeMillis() {
        return startTimeMillis;
    }

    /** 取（必要时创建）某个输出的计数器。 */
    public OutputCounters output(String outputId) {
        return outputs.computeIfAbsent(outputId, OutputCounters::new);
    }

    public Map<String, OutputCounters> outputs() {
        return outputs;
    }

    /** 取（必要时创建）某个输入的计数器。 */
    public InputCounters input(String inputId) {
        return inputs.computeIfAbsent(inputId, InputCounters::new);
    }

    /** 注册输入静态信息（类型与目标），供状态口与前端观测展示。 */
    public void registerInput(String inputId, String type, String target) {
        InputCounters c = input(inputId);
        if (type != null && !type.isEmpty()) {
            c.type = type;
        }
        if (target != null) {
            c.target = target;
        }
    }

    public Map<String, InputCounters> inputs() {
        return inputs;
    }

    private Map<String, Object> inputSnapshots() {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, InputCounters> e : new TreeMap<>(inputs).entrySet()) {
            out.put(e.getKey(), e.getValue().snapshot());
        }
        return out;
    }

    // ------------------------------------------------------------ 全局计数

    public long readEvents() {
        return readEvents.get();
    }

    public void addReadEvent() {
        readEvents.incrementAndGet();
    }

    public long jsonParseFailures() {
        return jsonParseFailures.get();
    }

    public void addJsonParseFailure() {
        jsonParseFailures.incrementAndGet();
    }

    public long activeFiles() {
        return activeFiles.get();
    }

    public void setActiveFiles(long n) {
        activeFiles.set(n);
    }

    public long registrySaves() {
        return registrySaves.get();
    }

    public void addRegistrySave() {
        registrySaves.incrementAndGet();
    }

    public long processorDropped() {
        return processorDropped.get();
    }

    public void addProcessorDropped() {
        processorDropped.incrementAndGet();
    }

    public long processorErrors() {
        return processorErrors.get();
    }

    public void addProcessorError() {
        processorErrors.incrementAndGet();
    }

    public void addDroppedEvents(long n) {
        pipelineDropped.addAndGet(n);
    }

    // ------------------------------------------------------------ 输出聚合（兼容旧字段）

    public long sentEvents() {
        return sum(c -> c.sentEvents.get());
    }

    public long sentBatches() {
        return sum(c -> c.sentBatches.get());
    }

    public long sendFailures() {
        return sum(c -> c.sendFailures.get());
    }

    public long retries() {
        return sum(c -> c.retries.get());
    }

    public long droppedEvents() {
        return pipelineDropped.get() + sum(c -> c.droppedEvents.get());
    }

    public long heartbeats() {
        return sum(c -> c.heartbeats.get());
    }

    public long heartbeatFailures() {
        return sum(c -> c.heartbeatFailures.get());
    }

    public long spooledEvents() {
        return sum(c -> c.spooledEvents.get());
    }

    public long spoolBatches() {
        return sum(c -> c.spoolBatches.get());
    }

    public long replayedBatches() {
        return sum(c -> c.replayedBatches.get());
    }

    public long spoolPending() {
        return sum(c -> c.spoolPending.get());
    }

    public long spoolPendingBytes() {
        return sum(c -> c.spoolPendingBytes.get());
    }

    public long queueDepth() {
        return sum(c -> c.queueDepth.get());
    }

    public long filteredEvents() {
        return sum(c -> c.filteredEvents.get());
    }

    public long lastSendAtMillis() {
        long max = 0L;
        for (OutputCounters c : outputs.values()) {
            max = Math.max(max, c.lastSendAtMillis);
        }
        return max;
    }

    public String lastError() {
        String latest = lastError;
        long latestAt = 0L;
        for (OutputCounters c : outputs.values()) {
            if (c.lastErrorAtMillis > latestAt && !c.lastError.isEmpty()) {
                latestAt = c.lastErrorAtMillis;
                latest = c.lastError;
            }
        }
        return latest;
    }

    /** 所有输出当前都没有连续失败即认为健康。 */
    public boolean healthy() {
        for (OutputCounters c : outputs.values()) {
            if (c.consecutiveFailures > 0) {
                return false;
            }
        }
        return true;
    }

    private long sum(java.util.function.ToLongFunction<OutputCounters> f) {
        long total = 0L;
        for (OutputCounters c : outputs.values()) {
            total += f.applyAsLong(c);
        }
        return total;
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("startTimeMillis", startTimeMillis);
        m.put("uptimeMillis", System.currentTimeMillis() - startTimeMillis);
        m.put("readEvents", readEvents.get());
        m.put("sentEvents", sentEvents());
        m.put("sentBatches", sentBatches());
        m.put("sendFailures", sendFailures());
        m.put("retries", retries());
        m.put("droppedEvents", droppedEvents());
        m.put("filteredEvents", filteredEvents());
        m.put("jsonParseFailures", jsonParseFailures.get());
        m.put("heartbeats", heartbeats());
        m.put("heartbeatFailures", heartbeatFailures());
        m.put("activeFiles", activeFiles.get());
        m.put("queueSize", queueDepth());
        m.put("registrySaves", registrySaves.get());
        m.put("spooledEvents", spooledEvents());
        m.put("spoolBatches", spoolBatches());
        m.put("replayedBatches", replayedBatches());
        m.put("spoolPending", spoolPending());
        m.put("spoolPendingBytes", spoolPendingBytes());
        m.put("processorDropped", processorDropped.get());
        m.put("processorErrors", processorErrors.get());
        m.put("lastSendAtMillis", lastSendAtMillis());
        m.put("lastError", lastError());
        m.put("healthy", healthy());
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, OutputCounters> e : new TreeMap<>(outputs).entrySet()) {
            out.put(e.getKey(), e.getValue().snapshot());
        }
        m.put("outputs", out);
        m.put("inputs", inputSnapshots());
        return m;
    }

    /** 单个输入的计数（接收/被处理器丢弃/最近事件时间）。 */
    public static final class InputCounters {
        public final String id;
        volatile String type = "";
        volatile String target = "";
        final AtomicLong received = new AtomicLong();
        final AtomicLong dropped = new AtomicLong();
        volatile long lastEventAtMillis = 0L;

        InputCounters(String id) {
            this.id = id;
        }

        public void recordReceived() {
            received.incrementAndGet();
            lastEventAtMillis = System.currentTimeMillis();
        }

        public void recordDropped() {
            dropped.incrementAndGet();
            lastEventAtMillis = System.currentTimeMillis();
        }

        public long received() {
            return received.get();
        }

        public long dropped() {
            return dropped.get();
        }

        public String type() {
            return type;
        }

        public String target() {
            return target;
        }

        public Map<String, Object> snapshot() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", id);
            m.put("type", type);
            m.put("target", target);
            m.put("received", received.get());
            m.put("dropped", dropped.get());
            m.put("lastEventAtMillis", lastEventAtMillis);
            return m;
        }
    }

    /** 单个输出的计数（每个输出一条独立队列/线程/盘存，统计互不干扰）。 */
    public static final class OutputCounters {
        public final String id;

        final AtomicLong sentEvents = new AtomicLong();
        final AtomicLong sentBatches = new AtomicLong();
        final AtomicLong sendFailures = new AtomicLong();
        final AtomicLong retries = new AtomicLong();
        final AtomicLong droppedEvents = new AtomicLong();
        final AtomicLong skippedEvents = new AtomicLong();
        final AtomicLong filteredEvents = new AtomicLong();
        final AtomicLong spooledEvents = new AtomicLong();
        final AtomicLong spoolBatches = new AtomicLong();
        final AtomicLong replayedBatches = new AtomicLong();
        final AtomicLong spoolPending = new AtomicLong();
        final AtomicLong spoolPendingBytes = new AtomicLong();
        final AtomicLong queueDepth = new AtomicLong();
        final AtomicLong heartbeats = new AtomicLong();
        final AtomicLong heartbeatFailures = new AtomicLong();

        volatile int consecutiveFailures = 0;
        volatile long lastSendAtMillis = 0L;
        volatile long lastErrorAtMillis = 0L;
        volatile String lastError = "";

        OutputCounters(String id) {
            this.id = id;
        }

        public void recordSent(long events) {
            sentEvents.addAndGet(events);
            sentBatches.incrementAndGet();
            lastSendAtMillis = System.currentTimeMillis();
            consecutiveFailures = 0;
        }

        public void recordSendFailure(Throwable error) {
            sendFailures.incrementAndGet();
            consecutiveFailures++;
            lastErrorAtMillis = System.currentTimeMillis();
            if (error != null) {
                lastError = error.getClass().getSimpleName() + ": " + error.getMessage();
            }
        }

        public void recordRetry() {
            retries.incrementAndGet();
        }

        public void recordDropped(long n) {
            droppedEvents.addAndGet(n);
        }

        public void recordSkipped(long n) {
            skippedEvents.addAndGet(n);
        }

        public void recordFiltered(long n) {
            filteredEvents.addAndGet(n);
        }

        public void recordSpooled(long n) {
            spooledEvents.addAndGet(n);
        }

        public void recordSpoolBatch() {
            spoolBatches.incrementAndGet();
        }

        public void recordReplayedBatch() {
            replayedBatches.incrementAndGet();
        }

        public void setSpoolPending(long batches, long bytes) {
            spoolPending.set(batches);
            spoolPendingBytes.set(bytes);
        }

        public void setQueueDepth(long n) {
            queueDepth.set(n);
        }

        public void recordHeartbeat(boolean ok, Throwable error) {
            if (ok) {
                heartbeats.incrementAndGet();
            } else {
                heartbeatFailures.incrementAndGet();
                lastErrorAtMillis = System.currentTimeMillis();
                if (error != null) {
                    lastError = error.getClass().getSimpleName() + ": " + error.getMessage();
                }
            }
        }

        public long sentEvents() {
            return sentEvents.get();
        }

        public long sentBatches() {
            return sentBatches.get();
        }

        public long sendFailures() {
            return sendFailures.get();
        }

        public long droppedEvents() {
            return droppedEvents.get();
        }

        public long filteredEvents() {
            return filteredEvents.get();
        }

        public long spoolPending() {
            return spoolPending.get();
        }

        public long spoolPendingBytes() {
            return spoolPendingBytes.get();
        }

        public long queueDepth() {
            return queueDepth.get();
        }

        public int consecutiveFailures() {
            return consecutiveFailures;
        }

        public String lastError() {
            return lastError;
        }

        public Map<String, Object> snapshot() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("sentEvents", sentEvents.get());
            m.put("sentBatches", sentBatches.get());
            m.put("sendFailures", sendFailures.get());
            m.put("retries", retries.get());
            m.put("droppedEvents", droppedEvents.get());
            m.put("skippedEvents", skippedEvents.get());
            m.put("filteredEvents", filteredEvents.get());
            m.put("spooledEvents", spooledEvents.get());
            m.put("spoolBatches", spoolBatches.get());
            m.put("replayedBatches", replayedBatches.get());
            m.put("spoolPending", spoolPending.get());
            m.put("spoolPendingBytes", spoolPendingBytes.get());
            m.put("queueDepth", queueDepth.get());
            m.put("heartbeats", heartbeats.get());
            m.put("heartbeatFailures", heartbeatFailures.get());
            m.put("consecutiveFailures", consecutiveFailures);
            m.put("healthy", consecutiveFailures == 0);
            m.put("lastSendAtMillis", lastSendAtMillis);
            m.put("lastError", lastError);
            return m;
        }
    }
}
