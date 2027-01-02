package com.zifang.z.beat.registry;

import com.zifang.util.json.JsonUtil;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 位点登记簿：path -&gt; {fileKey, 各输出游标 offset, floor, updatedAt}，另存 journald 游标。
 *
 * <p>从 2.x 的「单一份 offset」升级为「每个输出一条确认游标」：多输出扇出时，
 * 各输出独立确认、互不拖累；输入续读位点取所有游标的最小值（至少一次语义），
 * 每个输出发送前跳过自己游标之前的重读事件（避免恢复后给健康输出重复投递）。</p>
 *
 * <p>{@code floor} 用于跳过历史文件（ignoreOlder）：未被任何输出确认时也把续读起点抬到该值。
 * 旧版 {@code apply(path, fileKey, offset)} / {@code offsetFor} 仍保留（等价于单一默认游标）。</p>
 */
public final class FileRegistry {

    /** 旧单游标 API 兼容用的游标名。 */
    private static final String LEGACY_CURSOR = "";

    public static final class Entry {
        public final String fileKey;
        /** 当前有效续读位点：max(floor, 所有游标的最小值)。 */
        public final long offset;
        public final long updatedAtMillis;

        public Entry(String fileKey, long offset) {
            this(fileKey, offset, 0L);
        }

        public Entry(String fileKey, long offset, long updatedAtMillis) {
            this.fileKey = fileKey == null ? "" : fileKey;
            this.offset = Math.max(0L, offset);
            this.updatedAtMillis = updatedAtMillis;
        }
    }

    private static final class PathState {
        String fileKey = "";
        long floor = 0L;
        long updatedAtMillis = 0L;
        final Map<String, Long> offsets = new LinkedHashMap<>();
    }

    private final Path file;
    private final Map<String, PathState> states = new LinkedHashMap<>();
    private final Map<String, String> inputCursors = new LinkedHashMap<>();

    public FileRegistry(Path file) {
        this.file = file;
        load();
    }

    // ------------------------------------------------------------------ 读

    /** 续读起点：所有输出游标最小值与 floor 的较大者；fileKey 变化视为新文件返回 0。 */
    public synchronized long offsetFor(String path, String fileKey) {
        PathState st = states.get(path);
        if (st == null) {
            return 0L;
        }
        if (fileKey != null && !fileKey.isEmpty() && !st.fileKey.isEmpty() && !st.fileKey.equals(fileKey)) {
            return 0L;
        }
        return effectiveOffset(st);
    }

    private static long effectiveOffset(PathState st) {
        long min = Long.MAX_VALUE;
        // 有具名输出游标时以具名游标为准；旧单游标（""）只在没有具名游标时生效
        for (Map.Entry<String, Long> e : st.offsets.entrySet()) {
            Long v = e.getValue();
            if (!LEGACY_CURSOR.equals(e.getKey()) && v != null && v < min) {
                min = v;
            }
        }
        if (min == Long.MAX_VALUE) {
            for (Long v : st.offsets.values()) {
                if (v != null && v < min) {
                    min = v;
                }
            }
        }
        long base = min == Long.MAX_VALUE ? 0L : min;
        return Math.max(base, st.floor);
    }

    /** 某输出是否已经确认过该位点（恢复后跳过重读用）。 */
    public synchronized boolean isAcked(String cursorId, String path, String fileKey, long offset) {
        PathState st = states.get(path);
        if (st == null) {
            return false;
        }
        if (fileKey != null && !fileKey.isEmpty() && !st.fileKey.isEmpty() && !st.fileKey.equals(fileKey)) {
            return false;
        }
        Long cursor = st.offsets.get(cursorId == null ? LEGACY_CURSOR : cursorId);
        return cursor != null && cursor >= offset;
    }

    public synchronized Entry entry(String path) {
        PathState st = states.get(path);
        if (st == null) {
            return null;
        }
        return new Entry(st.fileKey, effectiveOffset(st), st.updatedAtMillis);
    }

    public synchronized Map<String, Entry> snapshot() {
        Map<String, Entry> out = new LinkedHashMap<>();
        for (Map.Entry<String, PathState> e : states.entrySet()) {
            PathState st = e.getValue();
            out.put(e.getKey(), new Entry(st.fileKey, effectiveOffset(st), st.updatedAtMillis));
        }
        return Collections.unmodifiableMap(out);
    }

    public synchronized List<String> paths() {
        return new ArrayList<>(states.keySet());
    }

    public synchronized String fileKeyOf(String path) {
        PathState st = states.get(path);
        return st == null ? null : st.fileKey;
    }

    public synchronized long updatedAt(String path) {
        PathState st = states.get(path);
        return st == null ? 0L : st.updatedAtMillis;
    }

    /** journald 等无文件位点的输入游标。 */
    public synchronized String cursor(String inputId) {
        return inputCursors.get(inputId);
    }

    // ------------------------------------------------------------------ 写

    /** 旧单游标写法：等价于默认游标。 */
    public void apply(String path, String fileKey, long offset) {
        apply(LEGACY_CURSOR, path, fileKey, offset);
    }

    /** 某输出确认了一条（组）事件的位点。 */
    public synchronized void apply(String cursorId, String path, String fileKey, long offset) {
        String key = fileKey == null ? "" : fileKey;
        String cursor = cursorId == null ? LEGACY_CURSOR : cursorId;
        long safeOffset = Math.max(0L, offset);
        PathState st = states.get(path);
        if (st == null) {
            st = new PathState();
            st.fileKey = key;
            states.put(path, st);
        } else if (!key.isEmpty() && !st.fileKey.isEmpty() && !st.fileKey.equals(key)) {
            // 文件被轮转/替换：所有旧游标作废，新文件从头（或本次确认位点）开始
            st = new PathState();
            st.fileKey = key;
            states.put(path, st);
        } else if (st.fileKey.isEmpty() && !key.isEmpty()) {
            st.fileKey = key;
        }
        Long existing = st.offsets.get(cursor);
        long next = existing == null ? safeOffset : Math.max(existing, safeOffset);
        st.offsets.put(cursor, next);
        st.updatedAtMillis = System.currentTimeMillis();
    }

    /** 文件被截断（同 inode、size &lt; offset）：所有游标归零。 */
    public synchronized void reset(String path, String fileKey) {
        PathState st = new PathState();
        st.fileKey = fileKey == null ? "" : fileKey;
        st.updatedAtMillis = System.currentTimeMillis();
        states.put(path, st);
    }

    /**
     * 跳过历史内容（ignoreOlder）：把该文件的续读起点抬到 offset（不回退已有游标）。
     */
    public synchronized void advanceFloor(String path, String fileKey, long offset) {
        String key = fileKey == null ? "" : fileKey;
        long safeOffset = Math.max(0L, offset);
        PathState st = states.get(path);
        if (st == null || (!key.isEmpty() && !st.fileKey.isEmpty() && !st.fileKey.equals(key))) {
            st = new PathState();
            st.fileKey = key;
            states.put(path, st);
        }
        st.floor = Math.max(st.floor, safeOffset);
        st.updatedAtMillis = System.currentTimeMillis();
    }

    public synchronized void remove(String path) {
        states.remove(path);
    }

    public synchronized void setCursor(String inputId, String cursor) {
        if (inputId == null) {
            return;
        }
        if (cursor == null) {
            inputCursors.remove(inputId);
        } else {
            inputCursors.put(inputId, cursor);
        }
    }

    // ------------------------------------------------------------------ 持久化

    public synchronized void save() throws IOException {
        if (file == null) {
            return;
        }
        Path parent = file.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("version", 2);
        Map<String, Object> files = new LinkedHashMap<>();
        for (Map.Entry<String, PathState> e : states.entrySet()) {
            PathState st = e.getValue();
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("fileKey", st.fileKey);
            item.put("floor", st.floor);
            item.put("updatedAt", st.updatedAtMillis);
            Map<String, Object> offsets = new LinkedHashMap<>();
            for (Map.Entry<String, Long> o : st.offsets.entrySet()) {
                offsets.put(o.getKey(), o.getValue());
            }
            item.put("offsets", offsets);
            files.put(e.getKey(), item);
        }
        root.put("files", files);
        if (!inputCursors.isEmpty()) {
            root.put("cursors", new LinkedHashMap<>(inputCursors));
        }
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
            if (filesObj instanceof Map) {
                for (Map.Entry<?, ?> e : ((Map<?, ?>) filesObj).entrySet()) {
                    if (e.getKey() == null || !(e.getValue() instanceof Map)) continue;
                    Map<?, ?> item = (Map<?, ?>) e.getValue();
                    PathState st = new PathState();
                    Object fk = item.get("fileKey");
                    st.fileKey = fk == null ? "" : String.valueOf(fk);
                    Object offsetsObj = item.get("offsets");
                    if (offsetsObj instanceof Map) {
                        // v2 格式：每输出游标
                        for (Map.Entry<?, ?> o : ((Map<?, ?>) offsetsObj).entrySet()) {
                            if (o.getKey() == null || !(o.getValue() instanceof Number)) continue;
                            st.offsets.put(String.valueOf(o.getKey()),
                                    ((Number) o.getValue()).longValue());
                        }
                        Object floor = item.get("floor");
                        if (floor instanceof Number) {
                            st.floor = Math.max(0L, ((Number) floor).longValue());
                        }
                        Object updatedAt = item.get("updatedAt");
                        if (updatedAt instanceof Number) {
                            st.updatedAtMillis = ((Number) updatedAt).longValue();
                        }
                    } else {
                        // v1 旧格式：{offset, fileKey} -> 作为续读下限 floor（新输出游标确认后自然推进，不会卡死在旧值）
                        Object off = item.get("offset");
                        long offset = off instanceof Number ? ((Number) off).longValue() : 0L;
                        st.floor = Math.max(0L, offset);
                        st.updatedAtMillis = System.currentTimeMillis();
                    }
                    states.put(String.valueOf(e.getKey()), st);
                }
            }
            Object cursorsObj = root.get("cursors");
            if (cursorsObj instanceof Map) {
                for (Map.Entry<?, ?> e : ((Map<?, ?>) cursorsObj).entrySet()) {
                    if (e.getKey() != null && e.getValue() != null) {
                        inputCursors.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                    }
                }
            }
        } catch (IOException | RuntimeException e) {
            // 位点文件损坏：当作全新开始（会重读，但不至于起不来）；保留现场文件不动。
            System.err.println("[z-beat] 位点文件读取失败，按空位点启动: " + e.getMessage());
        }
    }
}
