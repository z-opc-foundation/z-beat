package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.input.FileLogInput;
import com.zifang.z.beat.input.HttpInput;
import com.zifang.z.beat.input.LogSource;
import com.zifang.z.beat.input.ProcessInput;
import com.zifang.z.beat.input.ProcessingSink;
import com.zifang.z.beat.input.SyslogInput;
import com.zifang.z.beat.output.CollectorClient;
import com.zifang.z.beat.output.FileOutput;
import com.zifang.z.beat.output.HttpOutput;
import com.zifang.z.beat.output.OutputClient;
import com.zifang.z.beat.output.SearchOutput;
import com.zifang.z.beat.output.TlsSupport;
import com.zifang.z.beat.pipeline.EventPipeline;
import com.zifang.z.beat.pipeline.OutputWorker;
import com.zifang.z.beat.pipeline.Spool;
import com.zifang.z.beat.processor.ProcessorChain;
import com.zifang.z.beat.registry.FileRegistry;
import com.zifang.z.beat.status.StatsHistory;
import com.zifang.z.beat.status.StatusHttpServer;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * z-beat 代理装配：多种输入源（经处理器链）-> 扇出管线 -> 多个独立输出，
 * 另带每输出心跳、位点登记簿、状态口（/stats /health /metrics /config /reload）与热重载。
 */
public final class BeatAgent {

    private volatile BeatConfig config;
    private final BeatStats stats = new BeatStats();
    private final FileRegistry registry;
    private final List<OutputClient> outputs = new ArrayList<>();
    private final EventPipeline pipeline;
    private final List<LogSource> inputs = new ArrayList<>();
    private final StatusHttpServer statusServer;
    private final StatsHistory statsHistory = new StatsHistory(stats, 300);
    private ScheduledExecutorService historyScheduler;
    private ScheduledExecutorService heartbeatScheduler;
    private ScheduledExecutorService configScheduler;
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private volatile Path configPath;
    private final Object reloadLock = new Object();

    public BeatAgent(BeatConfig config) {
        this(config, null);
    }

    public BeatAgent(BeatConfig config, Path configPath) {
        this.config = config;
        this.configPath = configPath;
        this.registry = new FileRegistry(Path.of(config.registry.path));

        List<OutputWorker> workers = new ArrayList<>();
        int index = 0;
        for (BeatConfig.Output out : config.outputs) {
            OutputClient client = createOutput(out);
            outputs.add(client);
            Spool spool = null;
            if (config.spool.enabled) {
                // 每个输出独立盘存目录：一个输出挂掉/盘存积压不影响其它输出
                spool = new Spool(Path.of(config.spool.path).resolve(out.id),
                        config.spool.maxBytes, config.spool.maxBatches);
            }
            workers.add(new OutputWorker(config.instanceId, out, client, registry, stats, spool,
                    config.queue.capacity, config.queue.stopFlushTimeoutMs));
            index++;
        }
        this.pipeline = new EventPipeline(workers);
        buildInputs(config);
        this.statusServer = config.http.enabled
                ? new StatusHttpServer(config.http.host, config.http.port, config.instanceId, stats,
                this::reloadNow, this::configSummary, statsHistory::points)
                : null;
    }

    private static OutputClient createOutput(BeatConfig.Output out) {
        String token = out.resolveAuthToken();
        SSLContext sslContext = TlsSupport.create(out.tls);
        switch (out.type) {
            case "http":
                return new HttpOutput(out.url, token, out.authHeader, out.authScheme, out.headers,
                        out.connectTimeoutMs, sslContext, out.compression);
            case "search":
                return new SearchOutput(out.url, out.index, token, out.authHeader, out.authScheme,
                        out.headers, out.connectTimeoutMs, sslContext, out.compression);
            case "file":
                return new FileOutput(out.path);
            case "observer":
            default:
                return new CollectorClient(out.host, out.port, token, out.connectTimeoutMs, sslContext);
        }
    }

    private List<LogSource> createInputs(BeatConfig cfg) {
        List<LogSource> list = new ArrayList<>();
        for (BeatConfig.LogInput in : cfg.inputs) {
            stats.registerInput(in.id, in.type, inputTarget(in));
            ProcessorChain chain = new ProcessorChain(in.processors);
            ProcessingSink sink = new ProcessingSink(in.id, chain, stats, pipeline::accept);
            switch (in.type) {
                case "syslog":
                    list.add(new SyslogInput(in, stats, sink));
                    break;
                case "journald":
                case "exec":
                    list.add(new ProcessInput(in, registry, stats, sink));
                    break;
                case "http":
                    list.add(new HttpInput(in, stats, sink));
                    break;
                default:
                    list.add(new FileLogInput(in, registry, stats, sink));
                    break;
            }
        }
        return list;
    }

    private static String inputTarget(BeatConfig.LogInput in) {
        switch (in.type) {
            case "log":
                return String.join(", ", in.paths);
            case "syslog":
                return in.protocol + "://" + in.host + ":" + in.port;
            case "http":
                String scheme = in.tls != null && in.tls.enabled ? "https://" : "http://";
                return scheme + in.host + ":" + in.port + in.httpPath;
            case "journald":
            case "exec":
            default:
                if (in.command == null || in.command.isEmpty()) {
                    return in.type;
                }
                return String.join(" ", in.command);
        }
    }

    private void buildInputs(BeatConfig cfg) {
        inputs.clear();
        inputs.addAll(createInputs(cfg));
    }

    public void start() throws IOException {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        pipeline.start();
        for (LogSource input : inputs) {
            input.start();
        }
        if (statusServer != null) {
            statusServer.start();
        }
        heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "z-beat-heartbeat");
            t.setDaemon(true);
            return t;
        });
        for (OutputWorker worker : pipeline.workers()) {
            heartbeatScheduler.scheduleAtFixedRate(() -> heartbeat(worker), 0L,
                    worker.output().heartbeatIntervalMs, TimeUnit.MILLISECONDS);
        }
        historyScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "z-beat-history");
            t.setDaemon(true);
            return t;
        });
        historyScheduler.scheduleAtFixedRate(statsHistory::record, 0L, 2000L, TimeUnit.MILLISECONDS);
        if (config.remoteConfig.enabled()) {
            configScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "z-beat-config");
                t.setDaemon(true);
                return t;
            });
            configScheduler.scheduleWithFixedDelay(this::pollRemoteConfig, 0L,
                    config.remoteConfig.intervalMs, TimeUnit.MILLISECONDS);
        }
    }

    /** 停止：先停输入（冲残留多行），再让管线冲队列/盘存，最后关心跳/状态口/连接。 */
    public void stop() {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        if (configScheduler != null) {
            configScheduler.shutdownNow();
            configScheduler = null;
        }
        synchronized (reloadLock) {
            for (LogSource input : inputs) {
                input.stop();
            }
            inputs.clear();
        }
        pipeline.stop();
        if (heartbeatScheduler != null) {
            heartbeatScheduler.shutdownNow();
            heartbeatScheduler = null;
        }
        if (historyScheduler != null) {
            historyScheduler.shutdownNow();
            historyScheduler = null;
        }
        if (statusServer != null) {
            statusServer.stop();
        }
        for (OutputClient out : outputs) {
            try {
                out.close();
            } catch (RuntimeException ignored) {
                // ignore
            }
        }
    }

    /**
     * 应用热重载后的配置：只允许输入列表变化；实例标识/输出/位点/盘存/队列/状态口变化必须重启进程。
     * 返回是否真的换了输入。
     */
    public boolean applyConfig(BeatConfig next) {
        if (next == null) {
            throw new IllegalArgumentException("配置不能为空");
        }
        synchronized (reloadLock) {
            BeatConfig cur = this.config;
            if (!sameRuntime(cur, next)) {
                throw new IllegalArgumentException("instanceId/outputs/registry/spool/queue/http 变更需重启进程");
            }
            String curFp = inputsFingerprint(cur);
            String nextFp = inputsFingerprint(next);
            this.config = next;
            if (curFp.equals(nextFp)) {
                return false;
            }
            if (!started.get() || stopped.get()) {
                buildInputs(next);
                return true;
            }
            List<LogSource> old = new ArrayList<>(inputs);
            for (LogSource s : old) {
                s.stop();
            }
            inputs.clear();
            inputs.addAll(createInputs(next));
            for (LogSource s : inputs) {
                s.start();
            }
            return true;
        }
    }

    public void setConfigPath(Path path) {
        this.configPath = path;
    }

    /** 本地配置文件热重载（状态口 POST /reload 或 SIGHUP 触发）。 */
    public Map<String, Object> reloadNow() {
        Map<String, Object> result = new LinkedHashMap<>();
        Path path = configPath;
        if (path == null) {
            result.put("ok", false);
            result.put("error", "未绑定本地配置文件路径");
            return result;
        }
        try {
            BeatConfig next = BeatConfig.load(path);
            boolean changed = applyConfig(next);
            result.put("ok", true);
            result.put("changed", changed);
            result.put("inputs", next.inputs.size());
            return result;
        } catch (IOException | RuntimeException e) {
            result.put("ok", false);
            result.put("error", e.getMessage());
            return result;
        }
    }

    private static boolean sameRuntime(BeatConfig a, BeatConfig b) {
        if (!a.instanceId.equals(b.instanceId)) return false;
        if (a.outputs.size() != b.outputs.size()) return false;
        for (int i = 0; i < a.outputs.size(); i++) {
            if (!a.outputs.get(i).fingerprint().equals(b.outputs.get(i).fingerprint())) {
                return false;
            }
        }
        if (!a.registry.path.equals(b.registry.path)) return false;
        if (a.spool.enabled != b.spool.enabled || !a.spool.path.equals(b.spool.path)
                || a.spool.maxBytes != b.spool.maxBytes || a.spool.maxBatches != b.spool.maxBatches) {
            return false;
        }
        if (a.queue.capacity != b.queue.capacity
                || a.queue.stopFlushTimeoutMs != b.queue.stopFlushTimeoutMs) {
            return false;
        }
        if (a.http.enabled != b.http.enabled || !a.http.host.equals(b.http.host)
                || a.http.port != b.http.port) {
            return false;
        }
        return true;
    }

    private static String inputsFingerprint(BeatConfig cfg) {
        StringBuilder sb = new StringBuilder();
        for (BeatConfig.LogInput in : cfg.inputs) {
            sb.append(in.fingerprint()).append('\n');
        }
        return sb.toString();
    }

    /** 状态口 GET /config 用：对外可看的脱敏配置摘要（不含密钥、不含密钥来源环境变量名）。 */
    private Map<String, Object> configSummary() {
        BeatConfig cfg = this.config;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("version", BeatMain.VERSION);
        m.put("instanceId", cfg.instanceId);
        List<Map<String, Object>> ins = new ArrayList<>();
        for (BeatConfig.LogInput in : cfg.inputs) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", in.id);
            item.put("type", in.type);
            item.put("processors", in.processors.size());
            if ("log".equals(in.type)) {
                item.put("paths", in.paths);
                item.put("format", in.format);
            } else if ("syslog".equals(in.type)) {
                item.put("protocol", in.protocol);
                item.put("listen", in.host + ":" + in.port);
                item.put("framing", in.framing);
            } else if ("http".equals(in.type)) {
                item.put("listen", in.host + ":" + in.port);
                item.put("path", in.httpPath);
                item.put("auth", !in.authTokenEnv.isEmpty() || !in.authTokenFile.isEmpty());
            }
            ins.add(item);
        }
        m.put("inputs", ins);
        List<Map<String, Object>> outs = new ArrayList<>();
        for (BeatConfig.Output out : cfg.outputs) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", out.id);
            item.put("type", out.type);
            if ("observer".equals(out.type)) {
                item.put("target", out.host + ":" + out.port);
            } else if ("http".equals(out.type) || "search".equals(out.type)) {
                item.put("target", out.url);
                item.put("compression", out.compression);
                if ("search".equals(out.type)) {
                    item.put("index", out.index);
                }
            } else {
                item.put("target", out.path);
            }
            item.put("batchSize", out.batchSize);
            item.put("flushIntervalMs", out.flushIntervalMs);
            outs.add(item);
        }
        m.put("outputs", outs);
        Map<String, Object> q = new LinkedHashMap<>();
        q.put("capacity", cfg.queue.capacity);
        q.put("stopFlushTimeoutMs", cfg.queue.stopFlushTimeoutMs);
        m.put("queue", q);
        Map<String, Object> sp = new LinkedHashMap<>();
        sp.put("enabled", cfg.spool.enabled);
        sp.put("path", cfg.spool.path);
        sp.put("maxBytes", cfg.spool.maxBytes);
        sp.put("maxBatches", cfg.spool.maxBatches);
        m.put("spool", sp);
        m.put("registry", Map.of("path", cfg.registry.path));
        m.put("remoteConfigEnabled", cfg.remoteConfig.enabled());
        return m;
    }

    private void pollRemoteConfig() {
        BeatConfig.RemoteConfig rc = config.remoteConfig;
        if (!rc.enabled() || stopped.get()) {
            return;
        }
        String body = null;
        try {
            HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            HttpRequest req = HttpRequest.newBuilder(URI.create(rc.url))
                    .timeout(Duration.ofSeconds(10)).GET().build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                body = resp.body();
                if (!rc.cachePath.isEmpty()) {
                    writeCache(rc.cachePath, body);
                }
            } else {
                System.err.println("[z-beat] 远端配置返回 " + resp.statusCode());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (IOException | RuntimeException e) {
            System.err.println("[z-beat] 远端配置拉取失败: " + e.getMessage());
        }
        if (body == null && !rc.cachePath.isEmpty()) {
            try {
                Path cache = Path.of(rc.cachePath);
                if (Files.isRegularFile(cache)) {
                    body = new String(Files.readAllBytes(cache), StandardCharsets.UTF_8);
                }
            } catch (IOException ignored) {
                // ignore
            }
        }
        if (body == null) {
            return;
        }
        try {
            BeatConfig next = BeatConfig.fromText(body, "远端配置为空");
            applyConfig(next);
        } catch (RuntimeException e) {
            System.err.println("[z-beat] 远端配置应用失败（保留当前配置）: " + e.getMessage());
        }
    }

    private static void writeCache(String cachePath, String body) {
        try {
            Path target = Path.of(cachePath).toAbsolutePath().normalize();
            if (target.getParent() != null) {
                Files.createDirectories(target.getParent());
            }
            Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
            Files.write(tmp, body.getBytes(StandardCharsets.UTF_8));
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            System.err.println("[z-beat] 远端配置缓存写入失败: " + e.getMessage());
        }
    }

    public BeatStats stats() {
        return stats;
    }

    public BeatConfig config() {
        return config;
    }

    public int statusPort() {
        return statusServer == null ? -1 : statusServer.port();
    }

    public FileRegistry registry() {
        return registry;
    }

    private void heartbeat(OutputWorker worker) {
        String outputId = worker.outputId();
        try {
            worker.client().sendHeartbeat(config.instanceId);
            stats.output(outputId).recordHeartbeat(true, null);
        } catch (IOException | RuntimeException e) {
            stats.output(outputId).recordHeartbeat(false, e);
        }
    }
}
