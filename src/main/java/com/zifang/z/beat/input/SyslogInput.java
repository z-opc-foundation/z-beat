package com.zifang.z.beat.input;

import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.output.TlsSupport;
import com.zifang.z.beat.pipeline.QueuedEvent;
import com.zifang.z.beat.processor.EventUtil;
import com.zifang.z.observer.core.model.LogEvent;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * syslog 输入：UDP / TCP / TLS（RFC5425）监听，解析 RFC3164 / RFC5424（含结构化数据）。
 *
 * <p>TCP/TLS 支持换行分帧与 RFC6587 octet-counting 分帧（{@code framing=auto} 自动识别）。
 * 解析成功时 event.message 为 MSG 正文，时间戳尽量还原为事件时间；解析不出时退化为原文。</p>
 */
public final class SyslogInput implements Runnable, LogSource {

    private static final Pattern PRI = Pattern.compile("^<(\\d{1,3})>(.*)$", Pattern.DOTALL);
    private static final Pattern RFC5424_HEAD = Pattern.compile(
            "^<(\\d{1,3})>(\\d{1,3})\\s+(\\S+)\\s+(\\S+)\\s+(\\S+)\\s+(\\S+)\\s+(\\S+)\\s+(.*)$",
            Pattern.DOTALL);
    private static final Pattern RFC3164 = Pattern.compile(
            "^<(\\d{1,3})>([A-Z][a-z]{2}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2})\\s+(\\S+)\\s+([^\\[:]+?)(?:\\[(\\d+)\\])?:\\s?(.*)$",
            Pattern.DOTALL);
    private static final DateTimeFormatter BSD_TS =
            DateTimeFormatter.ofPattern("yyyy MMM d HH:mm:ss", Locale.ENGLISH);

    private final BeatConfig.LogInput config;
    private final BeatStats stats;
    private final FileLogInput.Sink sink;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private volatile DatagramSocket udpSocket;
    private volatile ServerSocket tcpServer;
    private volatile Thread acceptThread;

    public SyslogInput(BeatConfig.LogInput config, BeatStats stats, FileLogInput.Sink sink) {
        this.config = config;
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
        Thread t = new Thread(this, "z-beat-syslog-" + config.id);
        t.setDaemon(true);
        acceptThread = t;
        t.start();
    }

    @Override
    public void stop() {
        running.set(false);
        DatagramSocket u = udpSocket;
        if (u != null) {
            u.close();
        }
        ServerSocket s = tcpServer;
        if (s != null) {
            try {
                s.close();
            } catch (IOException ignored) {
                // ignore
            }
        }
        for (Socket c : clients) {
            try {
                c.close();
            } catch (IOException ignored) {
                // ignore
            }
        }
        clients.clear();
        Thread t = acceptThread;
        if (t != null) {
            t.interrupt();
            try {
                t.join(2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            acceptThread = null;
        }
    }

    @Override
    public void run() {
        try {
            if ("udp".equals(config.protocol)) {
                runUdp();
            } else {
                runTcp();
            }
        } catch (IOException e) {
            if (running.get()) {
                System.err.println("[z-beat] syslog " + config.id + " 监听异常: " + e.getMessage());
            }
        }
    }

    private void runUdp() throws IOException {
        try (DatagramSocket socket = new DatagramSocket(
                new InetSocketAddress(config.host, config.port))) {
            udpSocket = socket;
            byte[] buf = new byte[65535];
            while (running.get()) {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                try {
                    socket.receive(packet);
                } catch (IOException e) {
                    if (!running.get() || socket.isClosed()) break;
                    throw e;
                }
                String text = new String(packet.getData(), packet.getOffset(), packet.getLength(),
                        StandardCharsets.UTF_8);
                for (String line : text.split("\\r?\\n")) {
                    if (!line.isEmpty()) {
                        emit(line);
                    }
                }
            }
        }
    }

    private void runTcp() throws IOException {
        ServerSocket server;
        if ("tls".equals(config.protocol)) {
            SSLContext ctx = TlsSupport.createServer(config.tls);
            SSLServerSocket ssl = (SSLServerSocket) ctx.getServerSocketFactory().createServerSocket();
            ssl.setReuseAddress(true);
            if ("require".equals(config.tls.clientAuth)) {
                ssl.setNeedClientAuth(true);
            } else if ("optional".equals(config.tls.clientAuth)) {
                ssl.setWantClientAuth(true);
            }
            ssl.bind(new InetSocketAddress(config.host, config.port));
            server = ssl;
        } else {
            server = new ServerSocket();
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress(config.host, config.port));
        }
        try (ServerSocket ignored = server) {
            tcpServer = server;
            while (running.get()) {
                Socket client;
                try {
                    client = server.accept();
                } catch (IOException e) {
                    if (!running.get() || server.isClosed()) break;
                    throw e;
                }
                clients.add(client);
                Thread handler = new Thread(() -> handleClient(client),
                        "z-beat-syslog-tcp-" + config.id);
                handler.setDaemon(true);
                handler.start();
            }
        }
    }

    private void handleClient(Socket client) {
        try (Socket c = client) {
            FramedReader reader = new FramedReader(c.getInputStream(), config.framing, config.maxLineBytes);
            String line;
            while (running.get() && (line = reader.next()) != null) {
                if (!line.isEmpty()) {
                    emit(line);
                }
            }
        } catch (IOException e) {
            // 客户端断开、TLS 握手失败或分帧错误：结束该连接
        } finally {
            clients.remove(client);
        }
    }

    private void emit(String line) {
        Map<String, String> fields = new LinkedHashMap<>();
        String level = "INFO";
        String message = line;
        Long decodedTs = null;
        boolean parsed = false;

        Matcher m = RFC5424_HEAD.matcher(line);
        if (m.matches()) {
            int priority = Integer.parseInt(m.group(1));
            level = applyPriority(priority, fields);
            fields.put("syslog.version", m.group(2));
            String tsText = m.group(3);
            if (!"-".equals(tsText)) {
                fields.put("syslog.timestamp", tsText);
                decodedTs = EventParser.parseTimestamp(tsText);
            }
            if (!"-".equals(m.group(4))) {
                fields.put("syslog.host", m.group(4));
            }
            if (!"-".equals(m.group(5))) {
                fields.put("syslog.app", m.group(5));
            }
            if (!"-".equals(m.group(6))) {
                fields.put("syslog.pid", m.group(6));
            }
            if (!"-".equals(m.group(7))) {
                fields.put("syslog.msgid", m.group(7));
            }
            String rest = m.group(8);
            if (rest.startsWith("-")) {
                message = stripOneSpace(rest.substring(1));
            } else if (rest.startsWith("[")) {
                SdResult sd = parseStructuredData(rest, fields);
                message = stripOneSpace(sd.tail);
            } else {
                message = rest;
            }
            parsed = true;
        } else {
            m = RFC3164.matcher(line);
            if (m.matches()) {
                level = applyPriority(Integer.parseInt(m.group(1)), fields);
                String tsText = m.group(2);
                fields.put("syslog.timestamp", tsText);
                fields.put("syslog.host", m.group(3));
                fields.put("syslog.app", m.group(4).trim());
                if (m.group(5) != null) {
                    fields.put("syslog.pid", m.group(5));
                }
                message = m.group(6);
                decodedTs = parseBsdTimestamp(tsText);
                parsed = true;
            } else {
                Matcher p = PRI.matcher(line);
                if (p.matches()) {
                    level = applyPriority(Integer.parseInt(p.group(1)), fields);
                    message = p.group(2);
                    parsed = true;
                }
            }
        }
        fields.put("syslog.protocol", config.protocol);
        LogEvent event = EventParser.build(config.id, message, config.fields, config.json,
                fields, stats, parsed ? level : "INFO", "z-beat");
        if (decodedTs != null) {
            event = EventUtil.withTimestamp(event, decodedTs);
        }
        try {
            sink.accept(new QueuedEvent(event, null));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String stripOneSpace(String s) {
        if (s.startsWith(" ")) {
            return s.substring(1);
        }
        return s;
    }

    private Long parseBsdTimestamp(String text) {
        try {
            String normalized = text.trim().replaceAll("\\s+", " ");
            LocalDateTime dt = LocalDateTime.parse(LocalDate.now().getYear() + " " + normalized, BSD_TS);
            return dt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static final class SdResult {
        final String tail;

        SdResult(String tail) {
            this.tail = tail;
        }
    }

    /**
     * 解析 RFC5424 STRUCTURED-DATA：一个或多个 {@code [id k="v" ...]} 段。
     * 字段写成 {@code syslog.sd.<sdId>.<param>}；返回结构段之后剩余的 MSG 文本。
     */
    static SdResult parseStructuredData(String text, Map<String, String> fields) {
        int i = 0;
        int n = text.length();
        while (i < n && text.charAt(i) == '[') {
            i++; // skip '['
            StringBuilder token = new StringBuilder();
            // 读 sd-id
            while (i < n && text.charAt(i) != ' ' && text.charAt(i) != ']') {
                token.append(text.charAt(i));
                i++;
            }
            String sdId = token.toString();
            while (i < n && text.charAt(i) != ']') {
                // 跳空格
                while (i < n && text.charAt(i) == ' ') {
                    i++;
                }
                if (i >= n || text.charAt(i) == ']') {
                    break;
                }
                StringBuilder key = new StringBuilder();
                while (i < n && text.charAt(i) != '=' && text.charAt(i) != ']') {
                    key.append(text.charAt(i));
                    i++;
                }
                if (i >= n || text.charAt(i) != '=') {
                    // 非法参数，跳过直到 ] 或空格
                    while (i < n && text.charAt(i) != ' ' && text.charAt(i) != ']') {
                        i++;
                    }
                    continue;
                }
                i++; // skip '='
                if (i < n && text.charAt(i) == '"') {
                    i++;
                    StringBuilder value = new StringBuilder();
                    while (i < n) {
                        char c = text.charAt(i);
                        if (c == '\\' && i + 1 < n) {
                            value.append(text.charAt(i + 1));
                            i += 2;
                            continue;
                        }
                        if (c == '"') {
                            i++;
                            break;
                        }
                        value.append(c);
                        i++;
                    }
                    if (!sdId.isEmpty() && key.length() > 0) {
                        fields.put("syslog.sd." + sdId + "." + key, value.toString());
                    }
                } else {
                    // 无引号值（不规范）：跳到空格/]
                    while (i < n && text.charAt(i) != ' ' && text.charAt(i) != ']') {
                        i++;
                    }
                }
            }
            if (i < n && text.charAt(i) == ']') {
                i++;
            }
        }
        return new SdResult(text.substring(Math.min(i, n)));
    }

    private static String applyPriority(int priority, Map<String, String> fields) {
        fields.put("syslog.facility", String.valueOf(priority / 8));
        int severity = priority % 8;
        fields.put("syslog.severity", String.valueOf(severity));
        if (severity <= 3) return "ERROR";
        if (severity == 4) return "WARN";
        if (severity <= 6) return "INFO";
        return "DEBUG";
    }

    /**
     * TCP/TLS 字节流分帧读取：支持换行分帧、RFC6587 octet-counting（{@code N MSG}），
     * auto 按首字节是否为数字自动判定；单帧超过 maxLineBytes 截断并丢弃余量。
     */
    private static final class FramedReader {
        private final InputStream in;
        private final String framing;
        private final int maxBytes;
        private final byte[] buf = new byte[8192];
        private int pos = 0;
        private int limit = 0;
        private Boolean octet;

        FramedReader(InputStream in, String framing, int maxBytes) {
            this.in = in;
            this.framing = framing == null ? "auto" : framing;
            this.maxBytes = maxBytes;
        }

        private int peek() throws IOException {
            if (pos >= limit) {
                limit = in.read(buf);
                pos = 0;
                if (limit <= 0) {
                    return -1;
                }
            }
            return buf[pos] & 0xff;
        }

        private int readByte() throws IOException {
            if (pos >= limit) {
                limit = in.read(buf);
                pos = 0;
                if (limit <= 0) {
                    return -1;
                }
            }
            return buf[pos++] & 0xff;
        }

        String next() throws IOException {
            if (octet == null) {
                if ("octet-counting".equals(framing)) {
                    octet = Boolean.TRUE;
                } else if ("newline".equals(framing)) {
                    octet = Boolean.FALSE;
                } else {
                    int b;
                    do {
                        b = readByte();
                    } while (b == '\n' || b == '\r');
                    if (b == -1) {
                        return null;
                    }
                    octet = b >= '0' && b <= '9';
                    if (octet) {
                        return readOctetFirst(b);
                    }
                    return readNewlineFirst(b);
                }
            }
            return octet ? readOctet() : readNewline();
        }

        private String readOctet() throws IOException {
            int b;
            do {
                b = readByte();
            } while (b == '\n' || b == '\r');
            if (b == -1) {
                return null;
            }
            return readOctetFirst(b);
        }

        private String readOctetFirst(int first) throws IOException {
            long len = 0;
            int b = first;
            while (true) {
                if (b < '0' || b > '9') {
                    throw new IOException("octet-counting 帧长度非法");
                }
                len = len * 10 + (b - '0');
                if (len > maxBytes) {
                    throw new IOException("octet-counting 帧长度超过上限: " + len);
                }
                b = readByte();
                if (b == ' ') {
                    break;
                }
                if (b == -1) {
                    throw new IOException("octet-counting 帧头不完整");
                }
            }
            byte[] data = new byte[(int) len];
            int off = 0;
            while (off < len) {
                int c = readByte();
                if (c == -1) {
                    return null;
                }
                data[off++] = (byte) c;
            }
            return new String(data, StandardCharsets.UTF_8);
        }

        private String readNewline() throws IOException {
            ByteArrayOutputStream out = new ByteArrayOutputStream(256);
            int b;
            boolean overflow = false;
            while ((b = readByte()) != -1) {
                if (b == '\n') {
                    break;
                }
                if (b == '\r') {
                    continue;
                }
                if (out.size() < maxBytes) {
                    out.write(b);
                } else {
                    overflow = true;
                }
            }
            if (b == -1 && out.size() == 0) {
                return null;
            }
            if (overflow) {
                // 已截断到 maxBytes；继续读到换行为止（循环已做到）
            }
            return out.toString(StandardCharsets.UTF_8);
        }

        private String readNewlineFirst(int first) throws IOException {
            ByteArrayOutputStream out = new ByteArrayOutputStream(256);
            if (first != '\r') {
                out.write(first);
            }
            int b;
            while ((b = readByte()) != -1) {
                if (b == '\n') {
                    break;
                }
                if (b == '\r') {
                    continue;
                }
                if (out.size() < maxBytes) {
                    out.write(b);
                }
            }
            if (b == -1 && out.size() == 0) {
                return null;
            }
            return out.toString(StandardCharsets.UTF_8);
        }
    }
}
