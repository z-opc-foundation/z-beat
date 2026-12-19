package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.input.FileLogInput;
import com.zifang.z.beat.output.CollectorClient;
import com.zifang.z.beat.pipeline.EventPipeline;
import com.zifang.z.beat.registry.FileRegistry;
import com.zifang.z.beat.status.StatusHttpServer;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** z-beat 代理装配：输入线程 -> 管线 -> 收端，另带心跳、位点与本地状态口。 */
public final class BeatAgent {

    private final BeatConfig config;
    private final BeatStats stats = new BeatStats();
    private final FileRegistry registry;
    private final CollectorClient client;
    private final EventPipeline pipeline;
    private final List<FileLogInput> inputs = new ArrayList<>();
    private final StatusHttpServer statusServer;
    private ScheduledExecutorService heartbeatScheduler;
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    public BeatAgent(BeatConfig config) {
        this.config = config;
        this.registry = new FileRegistry(Path.of(config.registry.path));
        String token = config.output.resolveAuthToken();
        this.client = new CollectorClient(config.output.host, config.output.port, token,
                config.output.connectTimeoutMs);
        this.pipeline = new EventPipeline(config.instanceId, config.output, registry, stats, client);
        for (BeatConfig.LogInput in : config.inputs) {
            inputs.add(new FileLogInput(in, registry, stats, pipeline::accept));
        }
        this.statusServer = config.http.enabled
                ? new StatusHttpServer(config.http.host, config.http.port, config.instanceId, stats)
                : null;
    }

    public void start() throws IOException {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        pipeline.start();
        for (FileLogInput input : inputs) {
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
    }

    /** 停止：先停输入（冲残留多行），再让管线冲队列，最后关心跳/状态口/连接。 */
    public void stop() {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        for (FileLogInput input : inputs) {
            input.stop();
        }
        pipeline.stop();
        if (heartbeatScheduler != null) {
            heartbeatScheduler.shutdownNow();
            heartbeatScheduler = null;
        }
        if (statusServer != null) {
            statusServer.stop();
        }
        client.close();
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
        try {
            client.sendHeartbeat(config.instanceId);
            stats.addHeartbeat();
        } catch (IOException | RuntimeException e) {
            stats.addHeartbeatFailure(e);
        }
    }
}
