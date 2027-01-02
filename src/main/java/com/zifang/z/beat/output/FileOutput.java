package com.zifang.z.beat.output;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.observer.core.model.LogBatch;
import com.zifang.z.observer.core.model.LogEvent;

import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * 文件输出：每条事件一行 NDJSON 追加写入配置的 path（每批 flush）。
 * 用于本机留档、离线排查、端到端联调；不负责日志轮转（轮转交给 logrotate/cron）。
 */
public final class FileOutput implements OutputClient {

    private final String name;
    private final Path path;
    private OutputStream out;

    public FileOutput(String path) {
        this.path = Path.of(path).toAbsolutePath().normalize();
        this.name = "file:" + this.path;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public synchronized void sendLogs(LogBatch batch) throws IOException {
        try {
            if (out == null) {
                Path parent = path.getParent();
                if (parent != null) {
                    Files.createDirectories(parent);
                }
                out = new BufferedOutputStream(new FileOutputStream(path.toFile(), true), 64 * 1024);
            }
            for (LogEvent event : batch.events()) {
                out.write(JsonUtil.toJson(EventDocuments.toMap(event)).getBytes(StandardCharsets.UTF_8));
                out.write('\n');
            }
            out.flush();
        } catch (IOException e) {
            closeQuietly();
            throw new IOException("file 输出写入失败 " + path + ": " + e.getMessage(), e);
        }
    }

    @Override
    public void sendHeartbeat(String instanceId) {
        // 本地文件输出无独立心跳。
    }

    @Override
    public synchronized void close() {
        closeQuietly();
    }

    private void closeQuietly() {
        if (out != null) {
            try {
                out.close();
            } catch (IOException ignored) {
                // ignore
            }
            out = null;
        }
    }
}
