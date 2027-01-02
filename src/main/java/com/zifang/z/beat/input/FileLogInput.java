package com.zifang.z.beat.input;

import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.pipeline.QueuedEvent;
import com.zifang.z.beat.processor.EventUtil;
import com.zifang.z.beat.registry.Checkpoint;
import com.zifang.z.beat.registry.FileRegistry;
import com.zifang.z.observer.core.model.LogEvent;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 按 glob 持续采集日志文件并转成 LogEvent 的输入源。
 *
 * <p>只处理以换行结尾的完整行；文件被截断（size &lt; 已读位点）从 0 重读，
 * 文件被轮转/替换（fileKey 变化）先冲掉旧文件尾巴再从新文件 0 读。
 * 多行合并按 start 行切分，超时/超行数/停机时冲刷。</p>
 */
public final class FileLogInput implements Runnable, LogSource {

    public interface Sink {
        void accept(QueuedEvent event) throws InterruptedException;
    }

    private static final int READ_CHUNK = 8192;
    /** kubelet CRI 容器日志行：2026-01-02T03:04:05.123456789Z stdout F message */
    private static final Pattern CRI_PATTERN = Pattern.compile(
            "^(\\S+)\\s+(stdout|stderr)\\s+([PF])\\s?(.*)$", Pattern.DOTALL);

    private final BeatConfig.LogInput config;
    private final FileRegistry registry;
    private final BeatStats stats;
    private final Sink sink;
    private final Object lock = new Object();
    private final Map<Path, TailState> states = new LinkedHashMap<>();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private volatile Thread thread;

    public FileLogInput(BeatConfig.LogInput config, FileRegistry registry, BeatStats stats, Sink sink) {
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
        Thread t = new Thread(this, "z-beat-input-" + config.id);
        t.setDaemon(true);
        thread = t;
        t.start();
    }

    /** 停止采集线程，并把各文件残留的多行/半行冲出去（此时管线仍需在运行）。 */
    @Override
    public void stop() {
        running.set(false);
        Thread t = thread;
        if (t != null) {
            t.interrupt();
            try {
                t.join(5000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            thread = null;
        }
        synchronized (lock) {
            try {
                flushAll(System.currentTimeMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void run() {
        long lastScan = 0L;
        while (running.get()) {
            long now = System.currentTimeMillis();
            try {
                synchronized (lock) {
                    if (now - lastScan >= config.scanIntervalMs || states.isEmpty()) {
                        scan(now);
                        lastScan = now;
                    }
                    readAll(now);
                    checkTimeouts(now);
                    closeIdle(now);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (RuntimeException e) {
                System.err.println("[z-beat] input " + config.id + " 轮询异常: " + e.getMessage());
            }
            try {
                Thread.sleep(Math.min(100L, Math.max(10L, config.scanIntervalMs)));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /** 测试用：同步执行一次扫描+读取+超时冲刷。 */
    public void pollOnce(long nowMillis) throws InterruptedException {
        synchronized (lock) {
            scan(nowMillis);
            readAll(nowMillis);
            checkTimeouts(nowMillis);
            closeIdle(nowMillis);
        }
    }

    public int activeFileCount() {
        synchronized (lock) {
            return states.size();
        }
    }

    private void scan(long nowMillis) throws InterruptedException {
        Set<Path> matched = new LinkedHashSet<>();
        for (String pattern : config.paths) {
            for (Path p : expand(pattern)) {
                if (Files.isRegularFile(p)) {
                    matched.add(p.toAbsolutePath().normalize());
                }
            }
        }
        // 已匹配但消失/被删除的文件：冲掉尾巴后移除状态
        List<Path> gone = new ArrayList<>();
        for (Path existing : states.keySet()) {
            if (!matched.contains(existing) && !Files.exists(existing)) {
                gone.add(existing);
            }
        }
        for (Path p : gone) {
            TailState st = states.remove(p);
            if (st != null) {
                flushState(st, true);
                closeRaf(st);
            }
        }
        for (Path p : matched) {
            if (states.containsKey(p)) continue;
            try {
                String fileKey = fileKeyOf(p);
                long size = Files.size(p);
                if (config.ignoreOlderMs > 0 && registry.entry(p.toString()) == null
                        && isOlderThan(p, nowMillis, config.ignoreOlderMs)) {
                    // 首次发现且文件过旧：把续读起点直接抬到文件尾，不补发历史内容
                    registry.advanceFloor(p.toString(), fileKey, size);
                }
                long persisted = registry.offsetFor(p.toString(), fileKey);
                long offset = persisted;
                if (offset > size) {
                    offset = 0L;
                    registry.reset(p.toString(), fileKey);
                }
                TailState st = new TailState(p, fileKey, offset);
                states.put(p, st);
                openRaf(st);
            } catch (IOException e) {
                System.err.println("[z-beat] 打开文件失败 " + p + ": " + e.getMessage());
            }
        }
        cleanInactive(nowMillis);
        stats.setActiveFiles(states.size());
    }

    private static boolean isOlderThan(Path p, long nowMillis, long thresholdMs) {
        try {
            long mtime = Files.getLastModifiedTime(p).toMillis();
            return nowMillis - mtime > thresholdMs;
        } catch (IOException e) {
            return false;
        }
    }

    /** clean_inactive：清理已消失且超过时限的位点条目，避免登记簿无限膨胀。 */
    private void cleanInactive(long nowMillis) {
        if (config.cleanInactiveMs <= 0 || registry == null) {
            return;
        }
        boolean changed = false;
        for (String registered : registry.paths()) {
            Path p = Paths.get(registered);
            if (states.containsKey(p) || Files.exists(p)) {
                continue;
            }
            if (!matchesAnyGlob(p, config.paths)) {
                continue;
            }
            long updatedAt = registry.updatedAt(registered);
            if (updatedAt > 0 && nowMillis - updatedAt >= config.cleanInactiveMs) {
                registry.remove(registered);
                changed = true;
            }
        }
        if (changed) {
            try {
                registry.save();
                stats.addRegistrySave();
            } catch (IOException e) {
                System.err.println("[z-beat] 清理位点后保存失败: " + e.getMessage());
            }
        }
    }

    /** 绝对路径是否匹配该输入的 glob（与 expand 使用同一套 glob 语义）。 */
    static boolean matchesAnyGlob(Path absPath, List<String> globs) {
        String rel = "/" + absPath.toAbsolutePath().normalize().toString().replace('\\', '/').replaceFirst("^/+", "");
        for (String g : globs) {
            String normalized = g.replace('\\', '/');
            if (!normalized.startsWith("/")) {
                normalized = Paths.get("").toAbsolutePath().normalize().toString().replace('\\', '/') + "/" + normalized;
            }
            String gRel = "/" + normalized.replaceFirst("^/+", "");
            if (Pattern.matches(toGlobRegex(gRel.substring(1)), rel.substring(1))) {
                return true;
            }
        }
        return false;
    }

    private void readAll(long nowMillis) throws InterruptedException {
        List<Path> broken = new ArrayList<>();
        for (TailState st : new ArrayList<>(states.values())) {
            try {
                if (!Files.exists(st.path)) {
                    flushState(st, true);
                    closeRaf(st);
                    broken.add(st.path);
                    continue;
                }
                String currentKey = fileKeyOf(st.path);
                if (!currentKey.equals(st.fileKey)) {
                    // 轮转/替换：旧文件尾巴先发完，再从头读新文件
                    flushState(st, true);
                    closeRaf(st);
                    long offset = registry.offsetFor(st.path.toString(), currentKey);
                    long size = Files.size(st.path);
                    if (offset > size) {
                        offset = 0L;
                        registry.reset(st.path.toString(), currentKey);
                    }
                    TailState fresh = new TailState(st.path, currentKey, offset);
                    states.put(st.path, fresh);
                    openRaf(fresh);
                    st = fresh;
                }
                long size = Files.size(st.path);
                if (size < st.readPos) {
                    // 截断：残留内容作废，从新内容 0 开始
                    if (st.multilineBuf.length() > 0) {
                        emitRecord(st, st.multilineBuf.toString(), 0L);
                        st.multilineBuf.setLength(0);
                        st.multilineLines = 0;
                    }
                    st.pending.clear();
                    st.readPos = 0L;
                    registry.reset(st.path.toString(), st.fileKey);
                    if (st.raf != null) {
                        st.raf.seek(0L);
                    }
                }
                boolean readSomething = readAvailable(st);
                if (readSomething) {
                    st.lastActivityAt = nowMillis;
                }
                if (st.raf != null && st.lastActivityAt > 0
                        && nowMillis - st.lastActivityAt >= config.closeInactiveMs) {
                    flushPartial(st);
                    flushMultiline(st);
                    closeRaf(st);
                }
            } catch (IOException e) {
                System.err.println("[z-beat] 读取失败 " + st.path + ": " + e.getMessage());
                closeRaf(st);
            }
        }
        for (Path p : broken) {
            states.remove(p);
        }
        stats.setActiveFiles(states.size());
    }

    private boolean readAvailable(TailState st) throws IOException, InterruptedException {
        if (st.raf == null) {
            openRaf(st);
            if (st.raf == null) return false;
        }
        // 只有文件后面有新内容才读
        if (st.raf.length() <= st.readPos) {
            return false;
        }
        st.raf.seek(st.readPos);
        byte[] chunk = new byte[READ_CHUNK];
        boolean any = false;
        int n;
        while ((n = st.raf.read(chunk)) > 0) {
            any = true;
            st.readPos += n;
            st.pending.write(chunk, 0, n);
            processCompleteLines(st);
            if (st.pending.size() > config.maxLineBytes) {
                // 超长无换行：强制作为一行发出，避免内存无界
                byte[] lineBytes = st.pending.toByteArray();
                st.pending.reset();
                String line = new String(lineBytes, 0, Math.min(lineBytes.length, config.maxLineBytes),
                        StandardCharsets.UTF_8);
                handleLine(st, line, st.readPos);
            }
        }
        return any;
    }

    private void processCompleteLines(TailState st) throws InterruptedException {
        while (true) {
            byte[] buf = st.pending.toByteArray();
            int nl = -1;
            for (int i = 0; i < buf.length; i++) {
                if (buf[i] == '\n') {
                    nl = i;
                    break;
                }
            }
            if (nl < 0) {
                return;
            }
            int lineLen = nl;
            if (lineLen > 0 && buf[lineLen - 1] == '\r') {
                lineLen--;
            }
            int remaining = buf.length - (nl + 1);
            long consumedOffset = st.readPos - remaining;
            String line = new String(buf, 0, lineLen, StandardCharsets.UTF_8);
            st.pending.reset();
            if (remaining > 0) {
                st.pending.write(buf, nl + 1, remaining);
            }
            handleLine(st, line, consumedOffset);
        }
    }

    private void handleLine(TailState st, String line, long consumedOffset) throws InterruptedException {
        BeatConfig.Multiline ml = config.multiline;
        if (ml == null) {
            emitRecord(st, line, consumedOffset);
            return;
        }
        if (st.multilineBuf.length() == 0) {
            st.multilineBuf.append(line);
            st.multilineLines = 1;
            st.multilineCheckpoint = consumedOffset;
            st.multilineStartedAt = System.currentTimeMillis();
            if (ml.maxLines <= 1) {
                emitPendingMultiline(st);
            }
            return;
        }
        if (ml.isStart(line)) {
            emitPendingMultiline(st);
            st.multilineBuf.append(line);
            st.multilineLines = 1;
            st.multilineCheckpoint = consumedOffset;
            st.multilineStartedAt = System.currentTimeMillis();
        } else {
            st.multilineBuf.append('\n').append(line);
            st.multilineLines++;
            st.multilineCheckpoint = consumedOffset;
        }
        if (st.multilineLines >= ml.maxLines) {
            emitPendingMultiline(st);
        }
    }

    private void emitPendingMultiline(TailState st) throws InterruptedException {
        if (st.multilineBuf.length() == 0) {
            return;
        }
        String record = st.multilineBuf.toString();
        long checkpoint = st.multilineCheckpoint;
        st.multilineBuf.setLength(0);
        st.multilineLines = 0;
        emitRecord(st, record, checkpoint);
    }

    private void flushMultiline(TailState st) throws InterruptedException {
        emitPendingMultiline(st);
    }

    private void flushPartial(TailState st) throws InterruptedException {
        if (st.pending.size() > 0) {
            byte[] bytes = st.pending.toByteArray();
            st.pending.reset();
            String line = new String(bytes, StandardCharsets.UTF_8);
            handleLine(st, line, st.readPos);
        }
        flushMultiline(st);
    }

    private void checkTimeouts(long nowMillis) throws InterruptedException {
        BeatConfig.Multiline ml = config.multiline;
        if (ml == null || ml.timeoutMs <= 0) {
            return;
        }
        for (TailState st : states.values()) {
            if (st.multilineBuf.length() > 0 && st.multilineStartedAt > 0
                    && nowMillis - st.multilineStartedAt >= ml.timeoutMs) {
                emitPendingMultiline(st);
            }
        }
    }

    private void closeIdle(long nowMillis) {
        for (TailState st : states.values()) {
            if (st.raf != null && st.lastActivityAt > 0
                    && nowMillis - st.lastActivityAt >= config.closeInactiveMs) {
                closeRaf(st);
            }
        }
    }

    private void flushState(TailState st, boolean emitResidual) throws InterruptedException {
        if (!emitResidual) {
            closeRaf(st);
            return;
        }
        flushPartial(st);
        flushMultiline(st);
        closeRaf(st);
    }

    private void flushAll(long nowMillis) throws InterruptedException {
        for (TailState st : new ArrayList<>(states.values())) {
            flushState(st, true);
        }
    }

    private void emitRecord(TailState st, String rawText, long checkpointOffset) throws InterruptedException {
        String text = rawText;
        Long decodedTs = null;
        Map<String, String> extraFields = new LinkedHashMap<>();
        extraFields.put("log.file.path", st.path.toString());
        extraFields.put("log.offset", String.valueOf(checkpointOffset));
        if ("cri".equals(config.format)) {
            Matcher m = CRI_PATTERN.matcher(rawText);
            if (m.matches()) {
                text = m.group(4);
                extraFields.put("container.stream", m.group(2));
                if ("P".equals(m.group(3))) {
                    extraFields.put("log.partial", "true");
                }
                decodedTs = EventParser.parseTimestamp(m.group(1));
            }
        } else if ("docker-json".equals(config.format)) {
            String trimmed = rawText.trim();
            if (trimmed.startsWith("{")) {
                try {
                    Object plain = com.zifang.util.json.JsonUtil.toPlainValue(com.zifang.util.json.JsonUtil.parse(trimmed));
                    if (plain instanceof Map) {
                        Map<?, ?> parsed = (Map<?, ?>) plain;
                        Object logVal = parsed.get("log");
                        if (logVal != null) {
                            String msg = String.valueOf(logVal);
                            // docker-json 的 log 字段自带换行
                            if (msg.endsWith("\n")) {
                                msg = msg.substring(0, msg.length() - 1);
                            }
                            text = msg;
                        }
                        Object streamVal = parsed.get("stream");
                        if (streamVal != null) {
                            extraFields.put("container.stream", String.valueOf(streamVal));
                        }
                        decodedTs = EventParser.parseTimestamp(parsed.get("time"));
                    }
                } catch (RuntimeException ignored) {
                    // 非 docker-json 行：按原文处理
                }
            }
        }
        LogEvent event = EventParser.build(config.id, text, config.fields, config.json, extraFields,
                stats, "INFO", "z-beat");
        if (decodedTs != null) {
            event = EventUtil.withTimestamp(event, decodedTs);
        }
        stats.addReadEvent();
        sink.accept(new QueuedEvent(event, new Checkpoint(st.path.toString(), st.fileKey, checkpointOffset)));
    }

    private void openRaf(TailState st) {
        if (st.raf != null) return;
        try {
            RandomAccessFile raf = new RandomAccessFile(st.path.toFile(), "r");
            raf.seek(Math.min(st.readPos, raf.length()));
            st.raf = raf;
        } catch (IOException e) {
            st.raf = null;
        }
    }

    private void closeRaf(TailState st) {
        if (st.raf != null) {
            try {
                st.raf.close();
            } catch (IOException ignored) {
                // ignore
            }
            st.raf = null;
        }
    }

    private static String fileKeyOf(Path path) throws IOException {
        BasicFileAttributes attrs = Files.readAttributes(path, BasicFileAttributes.class);
        Object key = attrs.fileKey();
        if (key != null) {
            return String.valueOf(key);
        }
        return attrs.creationTime().toMillis() + ":" + System.identityHashCode(path.getFileName());
    }

    /** 把 glob 展开成具体文件路径（支持 *、?、**；不跟随目录符号链接循环）。 */
    static List<Path> expand(String globPattern) {
        String normalized = globPattern.replace('\\', '/');
        if (!normalized.startsWith("/")) {
            normalized = Paths.get("").toAbsolutePath().normalize().toString().replace('\\', '/') + "/" + normalized;
        }
        int wildcard = firstWildcard(normalized);
        if (wildcard < 0) {
            Path p = Paths.get(normalized);
            return Files.isRegularFile(p) ? java.util.Collections.singletonList(p) : new ArrayList<>();
        }
        int slash = normalized.lastIndexOf('/', wildcard);
        String baseStr = slash <= 0 ? "/" : normalized.substring(0, slash);
        Path walkRoot = Paths.get(baseStr).normalize();
        if (!Files.isDirectory(walkRoot)) {
            return new ArrayList<>();
        }
        Path root = Paths.get("/");
        String relGlob = normalized.startsWith("/") ? normalized.substring(1) : normalized;
        Pattern fullPattern = Pattern.compile(toGlobRegex(relGlob));
        List<Path> result = new ArrayList<>();
        try {
            Files.walkFileTree(walkRoot, EnumSet.noneOf(FileVisitOption.class), 64, new SimpleFileVisitor<Path>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    if (!attrs.isRegularFile()) return FileVisitResult.CONTINUE;
                    String rel = root.relativize(file.toAbsolutePath().normalize()).toString().replace('\\', '/');
                    if (fullPattern.matcher(rel).matches()) {
                        result.add(file.toAbsolutePath().normalize());
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException exc) {
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            return result;
        }
        result.sort(Comparator.comparing(Path::toString));
        return result;
    }

    private static int firstWildcard(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '*' || c == '?' || c == '[' || c == '{') return i;
        }
        return -1;
    }

    private static String toGlobRegex(String glob) {
        StringBuilder sb = new StringBuilder("^");
        int i = 0;
        while (i < glob.length()) {
            char c = glob.charAt(i);
            if (c == '*') {
                if (i + 1 < glob.length() && glob.charAt(i + 1) == '*') {
                    if (i + 2 < glob.length() && glob.charAt(i + 2) == '/') {
                        sb.append("(?:.*/)?");
                        i += 3;
                        continue;
                    }
                    sb.append(".*");
                    i += 2;
                    continue;
                }
                sb.append("[^/]*");
            } else if (c == '?') {
                sb.append("[^/]");
            } else if ("\\.^$|()[]{}+".indexOf(c) >= 0) {
                sb.append('\\').append(c);
            } else {
                sb.append(c);
            }
            i++;
        }
        sb.append('$');
        return sb.toString();
    }

    private static final class ByteBufferLite {
        private byte[] data = new byte[256];
        private int len = 0;

        void write(byte[] src, int off, int n) {
            ensure(len + n);
            System.arraycopy(src, off, data, len, n);
            len += n;
        }

        int size() {
            return len;
        }

        byte[] toByteArray() {
            byte[] out = new byte[len];
            System.arraycopy(data, 0, out, 0, len);
            return out;
        }

        void clear() {
            len = 0;
        }

        void reset() {
            len = 0;
        }

        private void ensure(int cap) {
            if (cap <= data.length) return;
            int next = Math.max(cap, data.length * 2);
            byte[] grown = new byte[next];
            System.arraycopy(data, 0, grown, 0, len);
            data = grown;
        }
    }

    private final class TailState {
        final Path path;
        final String fileKey;
        long readPos;
        RandomAccessFile raf;
        final ByteBufferLite pending = new ByteBufferLite();
        final StringBuilder multilineBuf = new StringBuilder();
        int multilineLines = 0;
        long multilineCheckpoint = 0L;
        long multilineStartedAt = 0L;
        long lastActivityAt = System.currentTimeMillis();

        TailState(Path path, String fileKey, long startOffset) {
            this.path = path;
            this.fileKey = fileKey;
            this.readPos = Math.max(0L, startOffset);
        }
    }
}
