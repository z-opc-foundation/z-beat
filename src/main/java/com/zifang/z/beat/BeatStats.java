package com.zifang.z.beat;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** z-beat 运行期计数：本地看 /stats 与测试断言都用这一份。 */
public final class BeatStats {

    private final long startTimeMillis = System.currentTimeMillis();

    private final AtomicLong readEvents = new AtomicLong();
    private final AtomicLong sentEvents = new AtomicLong();
    private final AtomicLong sentBatches = new AtomicLong();
    private final AtomicLong sendFailures = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong droppedEvents = new AtomicLong();
    private final AtomicLong jsonParseFailures = new AtomicLong();
    private final AtomicLong heartbeats = new AtomicLong();
    private final AtomicLong heartbeatFailures = new AtomicLong();
    private final AtomicLong activeFiles = new AtomicLong();
    private final AtomicLong queueSize = new AtomicLong();
    private final AtomicLong registrySaves = new AtomicLong();
    private final AtomicLong queueDepth = new AtomicLong();
    private final AtomicLong spooledEvents = new AtomicLong();
    private final AtomicLong spoolBatches = new AtomicLong();
    private final AtomicLong replayedBatches = new AtomicLong();
    private final AtomicLong spoolPending = new AtomicLong();

    private volatile String lastError = "";
    private volatile long lastSendAtMillis = 0L;

    public long startTimeMillis() {
        return startTimeMillis;
    }

    public long readEvents() {
        return readEvents.get();
    }

    public void addReadEvent() {
        readEvents.incrementAndGet();
    }

    public long sentEvents() {
        return sentEvents.get();
    }

    public void addSentEvents(long n) {
        sentEvents.addAndGet(n);
        lastSendAtMillis = System.currentTimeMillis();
    }

    public long sentBatches() {
        return sentBatches.get();
    }

    public void addSentBatch() {
        sentBatches.incrementAndGet();
    }

    public long sendFailures() {
        return sendFailures.get();
    }

    public void addSendFailure(Throwable error) {
        sendFailures.incrementAndGet();
        if (error != null) {
            lastError = error.getClass().getSimpleName() + ": " + error.getMessage();
        }
    }

    public long retries() {
        return retries.get();
    }

    public void addRetry() {
        retries.incrementAndGet();
    }

    public long droppedEvents() {
        return droppedEvents.get();
    }

    public void addDroppedEvents(long n) {
        droppedEvents.addAndGet(n);
    }

    public long jsonParseFailures() {
        return jsonParseFailures.get();
    }

    public void addJsonParseFailure() {
        jsonParseFailures.incrementAndGet();
    }

    public long heartbeats() {
        return heartbeats.get();
    }

    public void addHeartbeat() {
        heartbeats.incrementAndGet();
    }

    public long heartbeatFailures() {
        return heartbeatFailures.get();
    }

    public void addHeartbeatFailure(Throwable error) {
        heartbeatFailures.incrementAndGet();
        if (error != null) {
            lastError = error.getClass().getSimpleName() + ": " + error.getMessage();
        }
    }

    public long activeFiles() {
        return activeFiles.get();
    }

    public void setActiveFiles(long n) {
        activeFiles.set(n);
    }

    public long queueDepth() {
        return queueDepth.get();
    }

    public void setQueueDepth(long n) {
        queueDepth.set(n);
    }

    public long registrySaves() {
        return registrySaves.get();
    }

    public void addRegistrySave() {
        registrySaves.incrementAndGet();
    }

    public long spooledEvents() {
        return spooledEvents.get();
    }

    public void addSpooled(long n) {
        spooledEvents.addAndGet(n);
    }

    public long spoolBatches() {
        return spoolBatches.get();
    }

    public void addSpoolBatch() {
        spoolBatches.incrementAndGet();
    }

    public long replayedBatches() {
        return replayedBatches.get();
    }

    public void addReplayedBatch() {
        replayedBatches.incrementAndGet();
    }

    public void setSpoolPending(long n) {
        spoolPending.set(n);
    }

    public long spoolPending() {
        return spoolPending.get();
    }

    public String lastError() {
        return lastError;
    }

    public long lastSendAtMillis() {
        return lastSendAtMillis;
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("startTimeMillis", startTimeMillis);
        m.put("uptimeMillis", System.currentTimeMillis() - startTimeMillis);
        m.put("readEvents", readEvents.get());
        m.put("sentEvents", sentEvents.get());
        m.put("sentBatches", sentBatches.get());
        m.put("sendFailures", sendFailures.get());
        m.put("retries", retries.get());
        m.put("droppedEvents", droppedEvents.get());
        m.put("jsonParseFailures", jsonParseFailures.get());
        m.put("heartbeats", heartbeats.get());
        m.put("heartbeatFailures", heartbeatFailures.get());
        m.put("activeFiles", activeFiles.get());
        m.put("queueSize", queueSize.get());
        m.put("registrySaves", registrySaves.get());
        m.put("spooledEvents", spooledEvents.get());
        m.put("spoolBatches", spoolBatches.get());
        m.put("replayedBatches", replayedBatches.get());
        m.put("spoolPending", spoolPending.get());
        m.put("lastSendAtMillis", lastSendAtMillis);
        m.put("lastError", lastError);
        return m;
    }
}
