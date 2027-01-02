package com.zifang.z.beat.input;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.pipeline.QueuedEvent;
import com.zifang.z.beat.registry.FileRegistry;
import com.zifang.z.observer.core.model.LogEvent;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 进程输入：{@code exec} 周期执行命令收集输出行；{@code journald} 持续跟随
 * {@code journalctl -f -o json} 并把 JSON 字段映射成日志字段。
 */
public final class ProcessInput implements Runnable, LogSource {

    private final BeatConfig.LogInput config;
    private final FileRegistry registry;
    private final BeatStats stats;
    private final FileLogInput.Sink sink;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile Process process;
    private volatile Thread worker;
    private volatile String pendingCursor;
    private volatile boolean cursorDirty = false;
    private volatile long lastCursorSaveAt = 0L;

    public ProcessInput(BeatConfig.LogInput config, BeatStats stats, FileLogInput.Sink sink) {
        this(config, null, stats, sink);
    }

    public ProcessInput(BeatConfig.LogInput config, FileRegistry registry, BeatStats stats,
                        FileLogInput.Sink sink) {
        this.config = config;
        this.registry = registry;
        this.stats = stats;
        this.sink = sink;
    }

    @Override
    public String id() {
        return config.id;
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        Thread t = new Thread(this, "z-beat-" + config.type + "-" + config.id);
        t.setDaemon(true);
        worker = t;
        t.start();
    }

    @Override
    public void stop() {
        running.set(false);
        Process p = process;
        if (p != null) {
            p.destroy();
            try {
                if (!p.waitFor(1500L, TimeUnit.MILLISECONDS)) {
                    p.destroyForcibly();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        Thread t = worker;
        if (t != null) {
            t.interrupt();
            try {
                t.join(2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            worker = null;
        }
        persistCursor(true);
    }

    /** 把 journald 游标写入登记簿；常规节流到每秒最多一次，停机时强制落盘。 */
    private void persistCursor(boolean force) {
        String cursor = pendingCursor;
        if (registry == null || cursor == null || cursor.isEmpty() || !cursorDirty) {
            return;
        }
        long now = System.currentTimeMillis();
        if (!force && now - lastCursorSaveAt < 1000L) {
            return;
        }
        registry.setCursor(config.id, cursor);
        try {
            registry.save();
            stats.addRegistrySave();
            cursorDirty = false;
            lastCursorSaveAt = now;
        } catch (IOException e) {
            System.err.println("[z-beat] journald 游标落盘失败: " + e.getMessage());
        }
    }

    /** 组装 journald 启动命令：未显式配置 command 时用 journalctl 默认参数并带游标续读。 */
    public List<String> journaldCommand() {
        if (!config.command.isEmpty()) {
            return new ArrayList<>(config.command);
        }
        List<String> cmd = new ArrayList<>();
        cmd.add("journalctl");
        cmd.add("-f");
        cmd.add("-o");
        cmd.add("json");
        cmd.add("--no-pager");
        String cursor = registry == null ? null : registry.cursor(config.id);
        if (cursor != null && !cursor.isEmpty()) {
            cmd.add("--after-cursor=" + cursor);
        } else if (config.since != null && !config.since.isEmpty()) {
            cmd.add("--since");
            cmd.add(config.since);
        }
        return cmd;
    }

    @Override
    public void run() {
        if ("journald".equals(config.type)) {
            runJournald();
        } else {
            runExec();
        }
    }

    private void runJournald() {
        long backoff = 500L;
        while (running.get()) {
            try {
                Process p = startProcess(journaldCommand());
                process = p;
                drainError(p.getErrorStream());
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while (running.get() && (line = reader.readLine()) != null) {
                        backoff = 500L;
                        if (!line.isEmpty()) {
                            emitJournald(line);
                        }
                    }
                }
                if (running.get()) {
                    p.waitFor(1, TimeUnit.SECONDS);
                    Thread.sleep(backoff);
                    backoff = Math.min(10000L, backoff * 2L);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (IOException e) {
                if (!running.get()) break;
                System.err.println("[z-beat] journald 输入启动失败: " + e.getMessage());
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
                backoff = Math.min(10000L, backoff * 2L);
            }
        }
    }

    private void runExec() {
        while (running.get()) {
            try {
                Process p = startProcess(config.command);
                process = p;
                drainError(p.getErrorStream());
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while (running.get() && (line = reader.readLine()) != null) {
                        if (!line.isEmpty()) {
                            emitRaw(line);
                        }
                    }
                }
                p.waitFor();
                sleep(config.intervalMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (IOException e) {
                if (!running.get()) break;
                System.err.println("[z-beat] exec 输入对 " + config.id + " 启动失败: " + e.getMessage());
                try {
                    sleep(config.intervalMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private Process startProcess(List<String> command) throws IOException {
        ProcessBuilder pb = new ProcessBuilder(new ArrayList<>(command));
        pb.redirectErrorStream(false);
        return pb.start();
    }

    private void drainError(InputStream err) {
        Thread t = new Thread(() -> {
            byte[] buf = new byte[1024];
            try (InputStream in = err) {
                while (in.read(buf) != -1) {
                    // drain only
                }
            } catch (IOException ignored) {
                // ignore
            }
        }, "z-beat-" + config.id + "-stderr");
        t.setDaemon(true);
        t.start();
    }

    private void sleep(long ms) throws InterruptedException {
        long deadline = System.currentTimeMillis() + ms;
        while (running.get()) {
            long left = deadline - System.currentTimeMillis();
            if (left <= 0) return;
            Thread.sleep(Math.min(200L, left));
        }
    }

    private void emitJournald(String line) {
        Map<String, String> fields = new LinkedHashMap<>(config.fields);
        String message = line;
        String level = "INFO";
        long timestamp = System.currentTimeMillis();
        try {
            Object plain = JsonUtil.toPlainValue(JsonUtil.parse(line));
            if (plain instanceof Map) {
                @SuppressWarnings("unchecked")
                Map<String, Object> parsed = (Map<String, Object>) plain;
                Object msg = parsed.get("MESSAGE");
                if (msg != null) {
                    message = String.valueOf(msg);
                }
                Object pri = parsed.get("PRIORITY");
                if (pri != null) {
                    level = journaldLevel(String.valueOf(pri));
                    fields.put("journald.priority", String.valueOf(pri));
                }
                Object ts = parsed.get("__REALTIME_TIMESTAMP");
                Long parsedTs = EventParser.parseTimestamp(
                        ts == null ? null : microsecondsToMillis(String.valueOf(ts)));
                if (parsedTs != null) {
                    timestamp = parsedTs;
                }
                Object cursorVal = parsed.get("__CURSOR");
                if (cursorVal != null) {
                    String cursor = String.valueOf(cursorVal);
                    if (!cursor.isEmpty() && !cursor.equals(pendingCursor)) {
                        pendingCursor = cursor;
                        cursorDirty = true;
                    }
                }
                for (Map.Entry<String, Object> e : parsed.entrySet()) {
                    String k = e.getKey();
                    if (k == null || e.getValue() == null) continue;
                    if (k.equals("MESSAGE") || k.equals("PRIORITY") || k.equals("__REALTIME_TIMESTAMP")) {
                        continue;
                    }
                    Object v = e.getValue();
                    fields.put(k, v instanceof Map || v instanceof List ? JsonUtil.toJson(v)
                            : String.valueOf(v));
                }
            }
        } catch (RuntimeException e) {
            stats.addJsonParseFailure();
        }
        LogEvent event = LogEvent.builder()
                .timestampMillis(timestamp)
                .level(level)
                .logger(config.id)
                .thread("z-beat")
                .message(message == null ? "" : message)
                .fields(fields)
                .build();
        stats.addReadEvent();
        persistCursor(false);
        try {
            sink.accept(new QueuedEvent(event, null));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Long microsecondsToMillis(String v) {
        try {
            long micros = Long.parseLong(v.trim());
            return micros / 1000L;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String journaldLevel(String priority) {
        int p;
        try {
            p = Integer.parseInt(priority.trim());
        } catch (NumberFormatException e) {
            return "INFO";
        }
        if (p <= 3) return "ERROR";
        if (p == 4) return "WARN";
        if (p <= 6) return "INFO";
        return "DEBUG";
    }

    private void emitRaw(String line) {
        LogEvent event = EventParser.build(config.id, line, config.fields, config.json,
                null, stats, "INFO", "z-beat");
        stats.addReadEvent();
        try {
            sink.accept(new QueuedEvent(event, null));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
