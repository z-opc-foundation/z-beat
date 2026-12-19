package com.zifang.z.beat;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.observer.core.model.LogBatch;
import com.zifang.z.observer.core.model.LogEvent;
import com.zifang.z.observer.core.protocol.CollectorAuth;
import com.zifang.z.observer.core.protocol.Frame;
import com.zifang.z.observer.core.protocol.FrameCodec;
import com.zifang.z.observer.core.protocol.FrameHeader;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 测试用收端：用真实 FrameCodec/CollectorAuth 解帧，但不起整个 z-observer-admin。
 * 校验选项与真实 CollectorServer 一致：配了密钥时第一帧必须是合法 AUTH，否则断连。
 */
final class FakeCollector implements Closeable {

    private final int requestedPort;
    private final byte[] secret;
    private final SSLContext serverSsl;
    private final boolean needClientAuth;
    private ServerSocket server;
    private volatile boolean running;
    private Thread acceptThread;

    final List<Frame> frames = new CopyOnWriteArrayList<>();
    final List<LogEvent> events = new CopyOnWriteArrayList<>();
    final List<LogBatch> batches = new CopyOnWriteArrayList<>();
    final AtomicInteger connections = new AtomicInteger();
    final AtomicInteger authOk = new AtomicInteger();
    final AtomicInteger authFail = new AtomicInteger();
    final AtomicInteger heartbeats = new AtomicInteger();

    FakeCollector(int port, String authSecret) {
        this(port, authSecret, null, false);
    }

    FakeCollector(int port, String authSecret, SSLContext serverSsl, boolean needClientAuth) {
        this.requestedPort = port;
        this.secret = authSecret == null || authSecret.isEmpty()
                ? null : authSecret.getBytes(StandardCharsets.UTF_8);
        this.serverSsl = serverSsl;
        this.needClientAuth = needClientAuth;
    }

    FakeCollector start() throws IOException {
        if (serverSsl != null) {
            SSLServerSocket sslServer = (SSLServerSocket) serverSsl.getServerSocketFactory()
                    .createServerSocket();
            sslServer.setNeedClientAuth(needClientAuth);
            server = sslServer;
        } else {
            server = new ServerSocket();
        }
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), requestedPort));
        running = true;
        acceptThread = new Thread(this::acceptLoop, "fake-collector-accept");
        acceptThread.setDaemon(true);
        acceptThread.start();
        return this;
    }

    int port() {
        return server == null ? requestedPort : server.getLocalPort();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket s = server.accept();
                connections.incrementAndGet();
                Thread h = new Thread(() -> handle(s), "fake-collector-conn");
                h.setDaemon(true);
                h.start();
            } catch (IOException e) {
                if (running) {
                    // ignore close race
                }
            }
        }
    }

    private void handle(Socket socket) {
        try (Socket s = socket; DataInputStream in = new DataInputStream(s.getInputStream())) {
            boolean authed = secret == null;
            boolean first = true;
            while (running) {
                Frame frame;
                try {
                    byte[] headerBytes = new byte[FrameHeader.HEADER_LENGTH];
                    in.readFully(headerBytes);
                    FrameHeader header = FrameCodec.decodeHeader(headerBytes);
                    byte[] body = new byte[header.bodyLength()];
                    in.readFully(body);
                    frame = FrameCodec.complete(headerBytes, body);
                } catch (EOFException eof) {
                    return;
                } catch (RuntimeException bad) {
                    return;
                }
                if (secret != null && first) {
                    first = false;
                    if (frame.type() != com.zifang.z.observer.core.protocol.FrameType.AUTH
                            || !CollectorAuth.verify(secret, frame.body())) {
                        authFail.incrementAndGet();
                        return;
                    }
                    authed = true;
                    authOk.incrementAndGet();
                    frames.add(frame);
                    continue;
                }
                if (!authed) {
                    authFail.incrementAndGet();
                    return;
                }
                frames.add(frame);
                switch (frame.type()) {
                    case LOG_BATCH: {
                        String json = new String(frame.body(), StandardCharsets.UTF_8);
                        LogBatch batch = JsonUtil.fromJson(json, LogBatch.class);
                        synchronized (events) {
                            batches.add(batch);
                            events.addAll(batch.events());
                            events.notifyAll();
                        }
                        break;
                    }
                    case HEARTBEAT:
                        heartbeats.incrementAndGet();
                        break;
                    case AUTH:
                        // 非首帧 AUTH 忽略
                        break;
                    default:
                        break;
                }
            }
        } catch (IOException ignored) {
            // connection closed
        }
    }

    List<LogEvent> awaitEvents(int count, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        synchronized (events) {
            while (events.size() < count) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) break;
                events.wait(Math.min(remaining, 100L));
            }
            return new ArrayList<>(events);
        }
    }

    List<String> messages() {
        List<String> out = new ArrayList<>();
        for (LogEvent e : new ArrayList<>(events)) {
            out.add(e.message());
        }
        return out;
    }

    @Override
    public void close() {
        running = false;
        if (server != null) {
            try {
                server.close();
            } catch (IOException ignored) {
                // ignore
            }
        }
        if (acceptThread != null) {
            acceptThread.interrupt();
        }
    }
}
