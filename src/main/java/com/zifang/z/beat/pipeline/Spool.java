package com.zifang.z.beat.pipeline;

import com.zifang.util.core.lang.NumberUtil;
import com.zifang.util.core.lang.StringUtil;
import com.zifang.util.json.JsonUtil;
import com.zifang.z.beat.registry.Checkpoint;
import com.zifang.z.observer.core.model.LogEvent;
import com.zifang.z.observer.core.model.ThrowableInfo;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 本地磁盘盘存：发送失败/停机时把未确认批次按文件落盘，进程重启或收端恢复后按顺序重放。
 *
 * <p>每个批次一个 JSON 文件（先写 .tmp 再原子改名），发送成功后删除，天然崩溃安全。
 * 盘存同时受 maxBytes 与 maxBatches 约束，满了以后回到队列背压，不无限吃盘。</p>
 */
public final class Spool {

    private final Path dir;
    private final long maxBytes;
    private final int maxBatches;
    private long seq = 0L;

    public Spool(Path dir, long maxBytes, int maxBatches) {
        this.dir = dir.toAbsolutePath().normalize();
        this.maxBytes = maxBytes;
        this.maxBatches = maxBatches;
        try {
            Files.createDirectories(this.dir);
        } catch (IOException e) {
            System.err.println("[z-beat] 盘存目录创建失败: " + e.getMessage());
        }
    }

    public Path dir() {
        return dir;
    }

    public synchronized List<Path> pendingFiles() {
        if (!Files.isDirectory(dir)) {
            return Collections.emptyList();
        }
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir, "batch-*.json")) {
            for (Path p : ds) {
                if (Files.isRegularFile(p)) {
                    files.add(p);
                }
            }
        } catch (IOException e) {
            return Collections.emptyList();
        }
        files.sort((a, b) -> a.getFileName().toString().compareTo(b.getFileName().toString()));
        return files;
    }

    public synchronized int pendingCount() {
        return pendingFiles().size();
    }

    public synchronized long pendingBytes() {
        return pendingBytes(pendingFiles());
    }

    /** 给定盘存文件列表的字节数（避免调用方再扫一遍目录）。 */
    public long pendingBytes(List<Path> files) {
        long total = 0L;
        for (Path p : files) {
            try {
                total += Files.size(p);
            } catch (IOException ignored) {
                // ignore
            }
        }
        return total;
    }

    public synchronized boolean canAccept(long approxBytes) {
        return pendingCount() < maxBatches && pendingBytes() + Math.max(0L, approxBytes) <= maxBytes;
    }

    /** 追加一个未确认批次；返回是否落盘成功。 */
    public synchronized boolean append(List<QueuedEvent> batch, long approxBytes) {
        if (!canAccept(approxBytes)) {
            return false;
        }
        try {
            Files.createDirectories(dir);
            String name = String.format("batch-%013d-%06d.json", System.currentTimeMillis(),
                    (seq++ % 1_000_000));
            Path tmp = dir.resolve(name + ".tmp");
            Path target = dir.resolve(name);
            Files.write(tmp, JsonUtil.toJson(serialize(batch)).getBytes(StandardCharsets.UTF_8));
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            return true;
        } catch (IOException | RuntimeException e) {
            System.err.println("[z-beat] 盘存写入失败: " + e.getMessage());
            return false;
        }
    }

    public synchronized List<QueuedEvent> read(Path file) throws IOException {
        String text = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
        Object plain = JsonUtil.toPlainValue(JsonUtil.parse(text));
        if (!(plain instanceof Map)) {
            throw new IOException("盘存批次格式非法: " + file.getFileName());
        }
        Map<?, ?> root = (Map<?, ?>) plain;
        Object eventsObj = root.get("events");
        if (!(eventsObj instanceof List)) {
            throw new IOException("盘存批次缺少 events: " + file.getFileName());
        }
        List<QueuedEvent> out = new ArrayList<>();
        for (Object item : (List<?>) eventsObj) {
            if (!(item instanceof Map)) continue;
            Map<?, ?> m = (Map<?, ?>) item;
            Object evObj = m.get("event");
            if (!(evObj instanceof Map)) continue;
            Map<?, ?> em = (Map<?, ?>) evObj;
            Map<String, String> fields = new LinkedHashMap<>();
            Object fObj = em.get("fields");
            if (fObj instanceof Map) {
                for (Map.Entry<?, ?> e : ((Map<?, ?>) fObj).entrySet()) {
                    if (e.getKey() != null && e.getValue() != null) {
                        fields.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                    }
                }
            }
            ThrowableInfo throwable = null;
            String throwableJson = StringUtil.toString(em.get("throwableJson"), null);
            if (throwableJson != null && !throwableJson.isEmpty()) {
                try {
                    throwable = JsonUtil.fromJson(throwableJson, ThrowableInfo.class);
                } catch (RuntimeException ignored) {
                    // 异常信息丢失不影响主体事件
                }
            }
            LogEvent event = LogEvent.builder()
                    .timestampMillis(asLong(em.get("timestampMillis"), System.currentTimeMillis()))
                    .level(StringUtil.toString(em.get("level"), "INFO"))
                    .logger(StringUtil.toString(em.get("logger"), null))
                    .thread(StringUtil.toString(em.get("thread"), null))
                    .message(StringUtil.toString(em.get("message"), ""))
                    .traceId(StringUtil.toString(em.get("traceId"), null))
                    .spanId(StringUtil.toString(em.get("spanId"), null))
                    .throwable(throwable)
                    .fields(fields)
                    .build();
            Checkpoint checkpoint = null;
            Object cpObj = m.get("checkpoint");
            if (cpObj instanceof Map) {
                Map<?, ?> cm = (Map<?, ?>) cpObj;
                checkpoint = new Checkpoint(StringUtil.toString(cm.get("path"), null),
                        StringUtil.toString(cm.get("fileKey"), null),
                        asLong(cm.get("offset"), 0L));
            }
            boolean dropped = Boolean.TRUE.equals(m.get("dropped"));
            out.add(new QueuedEvent(event, checkpoint, dropped));
        }
        return out;
    }

    public synchronized void remove(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            System.err.println("[z-beat] 盘存删除失败: " + e.getMessage());
        }
    }

    private static Map<String, Object> serialize(List<QueuedEvent> batch) {
        List<Object> events = new ArrayList<>(batch.size());
        for (QueuedEvent q : batch) {
            Map<String, Object> item = new LinkedHashMap<>();
            Map<String, Object> ev = new LinkedHashMap<>();
            LogEvent e = q.event != null ? q.event : LogEvent.builder()
                    .timestampMillis(0L).level("INFO").logger(null).thread(null).message("")
                    .traceId(null).spanId(null).fields(Collections.emptyMap()).build();
            ev.put("timestampMillis", e.timestampMillis());
            ev.put("level", e.level());
            ev.put("logger", e.logger());
            ev.put("thread", e.thread());
            ev.put("message", e.message());
            if (e.traceId() != null) ev.put("traceId", e.traceId());
            if (e.spanId() != null) ev.put("spanId", e.spanId());
            if (e.throwable() != null) {
                ev.put("throwableJson", JsonUtil.toJson(e.throwable()));
            }
            ev.put("fields", new LinkedHashMap<>(e.fields()));
            item.put("event", ev);
            if (q.dropped) {
                item.put("dropped", true);
            }
            if (q.checkpoint != null) {
                Map<String, Object> cp = new LinkedHashMap<>();
                cp.put("path", q.checkpoint.path);
                cp.put("fileKey", q.checkpoint.fileKey);
                cp.put("offset", q.checkpoint.offset);
                item.put("checkpoint", cp);
            }
            events.add(item);
        }
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("version", 2);
        root.put("events", events);
        return root;
    }

    private static long asLong(Object v, long fallback) {
        return NumberUtil.toLong(v, fallback);
    }
}
