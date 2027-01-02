package com.zifang.z.beat;

import com.zifang.z.beat.config.BeatConfig;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.CountDownLatch;

/** z-beat 入口：-c 指定配置，-t 只校验配置，-v 输出版本。 */
public final class BeatMain {

    public static final String VERSION = "3.1.0";

    public static void main(String[] args) {
        String configPath = System.getenv("Z_BEAT_CONFIG");
        if (configPath == null || configPath.trim().isEmpty()) {
            configPath = "z-beat.json";
        }
        boolean configTest = false;
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if ("-c".equals(a) || "--config".equals(a)) {
                if (i + 1 >= args.length) {
                    System.err.println("缺少参数值: " + a);
                    System.exit(2);
                }
                configPath = args[++i];
            } else if ("-t".equals(a) || "--configtest".equals(a)) {
                configTest = true;
            } else if ("-v".equals(a) || "--version".equals(a)) {
                System.out.println("z-beat " + VERSION);
                return;
            } else if ("-h".equals(a) || "--help".equals(a)) {
                printHelp();
                return;
            } else {
                System.err.println("未知参数: " + a);
                printHelp();
                System.exit(2);
            }
        }

        BeatConfig config;
        try {
            Path path = Paths.get(configPath);
            config = BeatConfig.load(path);
            if (configTest) {
                StringBuilder outs = new StringBuilder();
                boolean anyAuth = false;
                for (BeatConfig.Output out : config.outputs) {
                    if (outs.length() > 0) outs.append(',');
                    String target;
                    if ("http".equals(out.type) || "search".equals(out.type)) {
                        target = out.url;
                    } else if ("file".equals(out.type)) {
                        target = out.path;
                    } else {
                        target = out.host + ":" + out.port;
                    }
                    outs.append(out.id).append('/').append(out.type).append(':').append(target);
                    if (out.resolveAuthToken() != null) {
                        anyAuth = true;
                    }
                }
                int processors = 0;
                for (BeatConfig.LogInput in : config.inputs) {
                    processors += in.processors.size();
                }
                System.out.println("Config OK: instanceId=" + config.instanceId
                        + " inputs=" + config.inputs.size()
                        + " processors=" + processors
                        + " outputs=" + outs
                        + " auth=" + (anyAuth ? "configured" : "none")
                        + " queueCapacity=" + config.queue.capacity
                        + " spool=" + (config.spool.enabled ? config.spool.path : "disabled")
                        + " registry=" + config.registry.path);
                return;
            }
            run(config, path);
        } catch (IllegalArgumentException e) {
            System.err.println("配置错误: " + e.getMessage());
            System.exit(1);
        } catch (Exception e) {
            System.err.println("启动失败: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void run(BeatConfig config, Path configPath) throws Exception {
        BeatAgent agent = new BeatAgent(config, configPath);
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                agent.stop();
            } finally {
                stopped.countDown();
            }
        }, "z-beat-shutdown"));
        // SIGHUP 触发热重载本地配置（远端配置由 remoteConfig 定时拉取）
        try {
            sun.misc.Signal.handle(new sun.misc.Signal("HUP"), sig -> agent.reloadNow());
        } catch (Throwable ignored) {
            // 非 POSIX 运行时无 SIGHUP
        }
        agent.start();
        System.out.println("z-beat " + VERSION + " started: instanceId=" + config.instanceId
                + " inputs=" + config.inputs.size()
                + " outputs=" + config.outputs.size()
                + " spool=" + (config.spool.enabled ? config.spool.path : "disabled")
                + " httpPort=" + agent.statusPort());
        stopped.await();
    }

    private static void printHelp() {
        System.out.println("用法: z-beat [-c z-beat.json] [-t] [-v]");
        System.out.println("  -c, --config <path>   配置文件路径（默认 $Z_BEAT_CONFIG 或 z-beat.json）");
        System.out.println("  -t, --configtest      只校验配置并退出");
        System.out.println("  -v, --version         输出版本");
        System.out.println("  -h, --help            输出帮助");
    }

    private BeatMain() {
    }
}
