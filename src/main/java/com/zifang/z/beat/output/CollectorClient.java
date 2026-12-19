package com.zifang.z.beat.output;

import com.zifang.z.observer.core.model.LogBatch;
import com.zifang.z.observer.core.protocol.CollectorAuth;
import com.zifang.z.observer.core.protocol.FrameCodec;
import com.zifang.z.observer.core.protocol.FrameHeader;
import com.zifang.z.observer.core.protocol.FrameType;

import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

/**
 * 收端同步发送客户端：直接说 z-observer 帧协议（AUTH 握手 + LOG_BATCH + HEARTBEAT）。
 *
 * <p>用 Java Socket 同步写而不是 Netty 异步上报：z-beat 的发送线程本身就在
 * 「发成功才推进位点」的语义上工作，同步等待写完成/异常才能判断这一批是否成功。</p>
 */
public final class CollectorClient implements OutputClient {

    private final String host;
    private final int port;
    private final byte[] authSecret;
    private final int connectTimeoutMs;
    private final SSLContext sslContext;

    private Socket socket;
    private OutputStream out;

    public CollectorClient(String host, int port, String authToken, int connectTimeoutMs) {
        this(host, port, authToken, connectTimeoutMs, null);
    }

    /** @param sslContext 非 null 时走 TLS（可选 mTLS 客户端证书），并校验服务端主机名。 */
    public CollectorClient(String host, int port, String authToken, int connectTimeoutMs,
                           SSLContext sslContext) {
        if (host == null || host.trim().isEmpty()) {
            throw new IllegalArgumentException("收端 host 必填");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("收端端口非法: " + port);
        }
        this.host = host.trim();
        this.port = port;
        this.connectTimeoutMs = connectTimeoutMs > 0 ? connectTimeoutMs : 3000;
        this.sslContext = sslContext;
        this.authSecret = (authToken == null || authToken.isEmpty())
                ? null : authToken.getBytes(StandardCharsets.UTF_8);
    }

    public synchronized boolean isConnected() {
        return socket != null && socket.isConnected() && !socket.isClosed();
    }

    @Override
    public String name() {
        return "observer:" + host + ":" + port + (sslContext != null ? "/tls" : "");
    }

    @Override
    public synchronized void sendLogs(LogBatch batch) throws IOException {
        if (batch == null) {
            throw new IllegalArgumentException("batch 必填");
        }
        byte[] body = com.zifang.util.json.JsonUtil.toJson(batch).getBytes(StandardCharsets.UTF_8);
        sendFrame(FrameType.LOG_BATCH, body);
    }

    @Override
    public synchronized void sendHeartbeat(String instanceId) throws IOException {
        if (instanceId == null || instanceId.isEmpty()) {
            throw new IllegalArgumentException("instanceId 必填");
        }
        String json = com.zifang.util.json.JsonUtil.toJson(
                Collections.singletonMap("instanceId", instanceId));
        sendFrame(FrameType.HEARTBEAT, json.getBytes(StandardCharsets.UTF_8));
    }

    private void sendFrame(FrameType type, byte[] body) throws IOException {
        if (body.length > FrameHeader.MAX_BODY_LENGTH) {
            throw new IOException("帧 body 超过上限: " + body.length + " > " + FrameHeader.MAX_BODY_LENGTH);
        }
        try {
            ensureConnected();
            byte[] raw = FrameCodec.encode(type, body);
            out.write(raw);
            out.flush();
        } catch (IOException e) {
            closeQuietly();
            throw e;
        }
    }

    private void ensureConnected() throws IOException {
        if (isConnected()) {
            return;
        }
        closeQuietly();
        Socket s = newSocket();
        try {
            s.connect(new InetSocketAddress(host, port), connectTimeoutMs);
            s.setTcpNoDelay(true);
            s.setKeepAlive(true);
            if (s instanceof SSLSocket) {
                // 主动完成握手：证书/主机名/客户端证书校验失败要在建连阶段就暴露
                ((SSLSocket) s).startHandshake();
            }
            OutputStream os = new BufferedOutputStream(s.getOutputStream());
            if (authSecret != null) {
                // 收端要求连接上的第一帧必须是 AUTH；握手失败（密钥不对）收端会断连，
                // 下一次写/读失败后再按退避重连。
                byte[] authBody = CollectorAuth.buildAuthBody(authSecret);
                os.write(FrameCodec.encode(FrameType.AUTH, authBody));
                os.flush();
            }
            this.socket = s;
            this.out = os;
        } catch (IOException e) {
            try {
                s.close();
            } catch (IOException ignored) {
                // ignore
            }
            throw e;
        }
    }

    private Socket newSocket() throws IOException {
        if (sslContext == null) {
            return new Socket();
        }
        SSLSocket ssl = (SSLSocket) sslContext.getSocketFactory().createSocket();
        SSLParameters params = ssl.getSSLParameters();
        params.setEndpointIdentificationAlgorithm("HTTPS");
        ssl.setSSLParameters(params);
        return ssl;
    }

    private void closeQuietly() {
        out = null;
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // ignore
            }
            socket = null;
        }
    }

    @Override
    public synchronized void close() {
        closeQuietly();
    }

    /** 测试/诊断用：当前是否配置了共享密钥（不暴露密钥值）。 */
    public boolean hasAuth() {
        return authSecret != null;
    }
}
