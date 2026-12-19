package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.input.FileLogInput;
import com.zifang.z.beat.input.LogSource;
import com.zifang.z.beat.input.ProcessInput;
import com.zifang.z.beat.input.SyslogInput;
import com.zifang.z.beat.output.CollectorClient;
import com.zifang.z.beat.output.HttpOutput;
import com.zifang.z.beat.output.OutputClient;
import com.zifang.z.beat.output.TlsSupport;
import com.zifang.z.beat.pipeline.EventPipeline;
import com.zifang.z.beat.pipeline.Spool;
import com.zifang.z.beat.registry.FileRegistry;
import com.zifang.z.beat.status.StatusHttpServer;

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

/** z-beat 代理装配：多种输入源 -> 管线 -> 一个/多个输出，另带心跳、位点、状态口与热重载。 */
public final class BeatAgent {

    private volatile BeatConfig config;
    private final BeatStats stats = new BeatStats();
    private final FileRegistry registry;
    private final List<OutputClient> outputs = new ArrayList<>();
    private final EventPipeline pipeline;
    private final List<LogSource> inputs = new ArrayList<>();
    private final StatusHttpServer statusServer;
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
        for (BeatConfig.Output out : config.outputs) {
            String token = out.resolveAuthToken();
            javax.net.ssl.SSLContext sslContext = TlsSupport.create(out.tls);
            if ("http".equals(out.type)) {
                outputs.add(new HttpOutput(out.url, token, out.authHeader, out.headers,
                        out.connectTimeoutMs, sslContext));
            } else {
                outputs.add(new CollectorClient(out.host, out.port, token, out.connectTimeoutMs,
                        sslContext));
            }
        }
        Spool spool = config.spool.enabled
                ? new Spool(Path.of(config.spool.path), config.spool.maxBytes, config.spool.maxBatches)
                : null;
        this.pipeline = new EventPipeline(config.instanceId, config.output, registry, stats,
                outputs, spool, 8192, 5000L);
        buildInputs(config);
        this.statusServer = config.http.enabled
                ? new StatusHttpServer(config.http.host, config.http.port, config.instanceId, stats,
                this::reloadNow)
                : null;
    }

    private List<LogSource> createInputs(BeatConfig cfg) {
        List<LogSource> list = new ArrayList<>();
        for (BeatConfig.LogInput in : cfg.inputs) {
            switch (in.type) {
                case "syslog":
                    list.add(new SyslogInput(in, stats, pipeline::accept));
                    break;
                case "journald":
                case "exec":
                    list.add(new ProcessInput(in, stats, pipeline::accept));
                    break;
                default:
                    list.add(new FileLogInput(in, registry, stats, pipeline::accept));
                    break;
            }
        }
        return list;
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
        heartbeatScheduler.scheduleAtFixedRate(this::heartbeat, 0L,
                config.output.heartbeatIntervalMs, TimeUnit.MILLISECONDS);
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
     * 应用热重载后的配置：只允许输入列表变化；实例标识/输出/位点/盘存/状态口变化必须重启进程。
     * 返回是否真的换了输入。
     */
    public boolean applyConfig(BeatConfig next) {
        if (next == null) {
            throw new IllegalArgumentException("配置不能为空");
        }
        synchronized (reloadLock) {
            BeatConfig cur = this.config;
            if (!sameRuntime(cur, next)) {
                throw new IllegalArgumentException("instanceId/outputs/registry/spool/http 变更需重启进程");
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

    private void heartbeat() {
        boolean ok = true;
        Throwable last = null;
        for (OutputClient out : outputs) {
            try {
                out.sendHeartbeat(config.instanceId);
            } catch (IOException | RuntimeException e) {
                ok = false;
                last = e;
            }
        }
        if (ok) {
            stats.addHeartbeat();
        } else {
            stats.addHeartbeatFailure(last);
        }
    }
}
