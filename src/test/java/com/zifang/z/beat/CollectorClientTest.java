package com.zifang.z.beat;

import com.zifang.z.beat.output.CollectorClient;
import com.zifang.z.observer.core.model.LogBatch;
import com.zifang.z.observer.core.model.LogEvent;
import com.zifang.z.observer.core.protocol.FrameType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CollectorClientTest {

    private static LogEvent event(String msg) {
        return LogEvent.builder()
                .timestampMillis(1700000000000L)
                .level("ERROR")
                .logger("app")
                .thread("main")
                .message(msg)
                .fields(Collections.singletonMap("traceId", "t-1"))
                .build();
    }

    @Test
    void 带密钥时先发AUTH再发日志批次与心跳() throws Exception {
        try (FakeCollector collector = new FakeCollector(0, "s3cret-token").start();
             CollectorClient client = new CollectorClient("127.0.0.1", collector.port(),
                     "s3cret-token", 1000)) {
            client.sendLogs(LogBatch.of("inst-1", List.of(event("hello"), event("world"))));
            client.sendHeartbeat("inst-1");

            List<LogEvent> got = collector.awaitEvents(2, 2000);
            long deadline = System.currentTimeMillis() + 2000;
            while (collector.heartbeats.get() < 1 && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(2, got.size());
            assertEquals("hello", got.get(0).message());
            assertEquals("world", got.get(1).message());
            assertEquals("t-1", got.get(0).fields().get("traceId"));
            assertEquals(1, collector.authOk.get());
            assertEquals(0, collector.authFail.get());
            assertEquals(1, collector.heartbeats.get());
            assertEquals(FrameType.AUTH, collector.frames.get(0).type());
            assertEquals(FrameType.LOG_BATCH, collector.frames.get(1).type());
            assertEquals(FrameType.HEARTBEAT, collector.frames.get(2).type());
            // 批次带 instanceId
            assertEquals("inst-1", collector.batches.get(0).instanceId());
        }
    }

    @Test
    void 未配置密钥时不发AUTH帧() throws Exception {
        try (FakeCollector collector = new FakeCollector(0, null).start();
             CollectorClient client = new CollectorClient("127.0.0.1", collector.port(), null, 1000)) {
            client.sendLogs(LogBatch.of("inst-1", List.of(event("no-auth"))));
            assertEquals(1, collector.awaitEvents(1, 2000).size());
            assertEquals(FrameType.LOG_BATCH, collector.frames.get(0).type());
            assertEquals(0, collector.authOk.get());
        }
    }

    @Test
    void 密钥不对时收端断连且客户端报发送失败() throws Exception {
        try (FakeCollector collector = new FakeCollector(0, "right-token").start();
             CollectorClient client = new CollectorClient("127.0.0.1", collector.port(),
                     "wrong-token", 500)) {
            IOException observed = null;
            long deadline = System.currentTimeMillis() + 4000;
            for (int i = 0; i < 80 && observed == null && System.currentTimeMillis() < deadline; i++) {
                try {
                    client.sendLogs(LogBatch.of("inst-1", List.of(event("x-" + i))));
                } catch (IOException e) {
                    observed = e;
                }
                Thread.sleep(20);
            }
            assertTrue(collector.authFail.get() >= 1, "收端应记录到鉴权失败");
            assertTrue(observed != null, "客户端最终应感知到断连");
            assertTrue(collector.events.isEmpty(), "鉴权失败后不应有日志事件入库");
        }
    }

    @Test
    void 端口不可达时报IOException且连接保持关闭() {
        try (CollectorClient client = new CollectorClient("127.0.0.1", 1, null, 200)) {
            assertThrows(IOException.class, () -> client.sendHeartbeat("inst-1"));
            assertTrue(!client.isConnected());
        }
    }
}
