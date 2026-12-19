package com.zifang.z.beat.registry;

import com.zifang.util.json.JsonUtil;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 文件读取位点登记簿：path -&gt; {offset, fileKey}。
 *
 * <p>位点只在批次成功发到收端之后才前进（至少一次语义）：崩溃重启会从上次确认位点重读，
 * 宁可重复也不丢。fileKey 用于识别日志轮转/文件被替换，key 变了就从 0 重新读。</p>
 */
public final class FileRegistry {

    public static final class Entry {
        public final String fileKey;
        public final long offset;

        public Entry(String fileKey, long offset) {
            this.fileKey = fileKey == null ? "" : fileKey;
            this.offset = Math.max(0L, offset);
        }
    }

    private final Path file;
    private final Map<String, Entry> entries = new ConcurrentHashMap<>();

    public FileRegistry(Path file) {
        this.file = file;
        load();
    }

    public long offsetFor(String path, String fileKey) {
        Entry e = entries.get(path);
        if (e == null) return 0L;
        if (fileKey != null && !fileKey.isEmpty() && !e.fileKey.isEmpty() && !e.fileKey.equals(fileKey)) {
            return 0L;
        }
        return e.offset;
    }

    public void apply(String path, String fileKey, long offset) {
        String key = fileKey == null ? "" : fileKey;
        long safeOffset = Math.max(0L, offset);
        entries.compute(path, (p, existing) -> {
            if (existing == null) {
                return new Entry(key, safeOffset);
            }
            boolean sameFile = existing.fileKey.isEmpty() || key.isEmpty() || existing.fileKey.equals(key);
            if (sameFile) {
                return new Entry(key.isEmpty() ? existing.fileKey : key,
                        Math.max(existing.offset, safeOffset));
            }
            // 文件被轮转/替换：新文件位点从头算，旧文件的更大 offset 不能覆盖新文件。
            return new Entry(key, safeOffset);
        });
    }

    /** 文件被截断（同 inode、size &lt; offset）：位点归零，后续从新内容头部开始记。 */
    public void reset(String path, String fileKey) {
        String key = fileKey == null ? "" : fileKey;
        entries.put(path, new Entry(key, 0L));
    }

    public Map<String, Entry> snapshot() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(entries));
    }

    public Entry entry(String path) {
        return entries.get(path);
    }

    public synchronized void save() throws IOException {
        if (file == null) {
            return;
        }
        Path parent = file.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Map<String, Object> root = new LinkedHashMap<>();
        Map<String, Object> files = new LinkedHashMap<>();
        for (Map.Entry<String, Entry> e : new LinkedHashMap<>(entries).entrySet()) {
            if (e.getValue() == null) continue;
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("offset", e.getValue().offset);
            item.put("fileKey", e.getValue().fileKey);
            files.put(e.getKey(), item);
        }
        root.put("version", 1);
        root.put("files", files);
        byte[] bytes = JsonUtil.toJsonPretty(root).getBytes(StandardCharsets.UTF_8);
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        Files.write(tmp, bytes);
        try {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private void load() {
        if (file == null || !Files.isRegularFile(file)) {
            return;
        }
        try {
            String text = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
            if (text.trim().isEmpty()) {
                return;
            }
            Object plain = JsonUtil.toPlainValue(JsonUtil.parse(text));
            if (!(plain instanceof Map)) {
                return;
            }
            Map<?, ?> root = (Map<?, ?>) plain;
            Object filesObj = root.get("files");
            if (!(filesObj instanceof Map)) {
                return;
            }
            for (Map.Entry<?, ?> e : ((Map<?, ?>) filesObj).entrySet()) {
                if (e.getKey() == null || !(e.getValue() instanceof Map)) continue;
                Map<?, ?> item = (Map<?, ?>) e.getValue();
                Object off = item.get("offset");
                long offset = off instanceof Number ? ((Number) off).longValue() : 0L;
                Object fk = item.get("fileKey");
                entries.put(String.valueOf(e.getKey()),
                        new Entry(fk == null ? "" : String.valueOf(fk), offset));
            }
        } catch (IOException | RuntimeException e) {
            // 位点文件损坏：当作全新开始（会重读，但不至于起不来）；保留现场文件不动。
            System.err.println("[z-beat] 位点文件读取失败，按空位点启动: " + e.getMessage());
        }
    }
}
