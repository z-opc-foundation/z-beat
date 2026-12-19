package com.zifang.z.beat.input;

import com.zifang.z.beat.BeatStats;
import com.zifang.z.beat.config.BeatConfig;
import com.zifang.z.beat.pipeline.QueuedEvent;
import com.zifang.z.observer.core.model.LogEvent;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** syslog 监听输入：UDP/TCP 收 RFC3164/5424 风格行，解析 PRI/主机/应用后转成 LogEvent。 */
public final class SyslogInput implements Runnable, LogSource {

    private static final Pattern PRI = Pattern.compile("^<(\\d{1,3})>(.*)$", Pattern.DOTALL);
    private static final Pattern RFC5424 = Pattern.compile(
            "^<(\\d{1,3})>\\d+\\s+(\\S+)\\s+(\\S+)\\s+(\\S+)\\s+(\\S+)\\s+(\\S+)\\s+(?:-|\\[.*?\\])\\s?(.*)$",
            Pattern.DOTALL);
    private static final Pattern RFC3164 = Pattern.compile(
            "^<(\\d{1,3})>([A-Z][a-z]{2}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2})\\s+(\\S+)\\s+([^\\[:]+?)(?:\\[(\\d+)\\])?:\\s?(.*)$",
            Pattern.DOTALL);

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
            if ("tcp".equals(config.protocol)) {
                runTcp();
            } else {
                runUdp();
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
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress(config.host, config.port));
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
                Thread handler = new Thread(() -> handleClient(client), "z-beat-syslog-tcp-" + config.id);
                handler.setDaemon(true);
                handler.start();
            }
        }
    }

    private void handleClient(Socket client) {
        try (Socket c = client;
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(c.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while (running.get() && (line = readLimited(reader)) != null) {
                if (!line.isEmpty()) {
                    emit(line);
                }
            }
        } catch (IOException e) {
            // 客户端断开是常态
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clients.remove(client);
        }
    }

    private String readLimited(BufferedReader reader) throws IOException, InterruptedException {
        StringBuilder sb = new StringBuilder();
        int ch;
        while ((ch = reader.read()) != -1) {
            if (ch == '\n') {
                break;
            }
            if (ch != '\r') {
                sb.append((char) ch);
            }
            if (sb.length() >= config.maxLineBytes) {
                break;
            }
        }
        if (ch == -1 && sb.length() == 0) {
            return null;
        }
        return sb.toString();
    }

    private void emit(String line) {
        Map<String, String> fields = new LinkedHashMap<>();
        String level = "INFO";
        Matcher m = RFC5424.matcher(line);
        boolean parsed = false;
        if (m.matches()) {
            level = applyPriority(Integer.parseInt(m.group(1)), fields);
            fields.put("syslog.host", m.group(3));
            fields.put("syslog.app", m.group(4));
            if (!"-".equals(m.group(5))) {
                fields.put("syslog.pid", m.group(5));
            }
            if (!"-".equals(m.group(2))) {
                fields.put("syslog.timestamp", m.group(2));
            }
            parsed = true;
        } else {
            m = RFC3164.matcher(line);
            if (m.matches()) {
                level = applyPriority(Integer.parseInt(m.group(1)), fields);
                fields.put("syslog.timestamp", m.group(2));
                fields.put("syslog.host", m.group(3));
                fields.put("syslog.app", m.group(4).trim());
                if (m.group(5) != null) {
                    fields.put("syslog.pid", m.group(5));
                }
                parsed = true;
            } else {
                Matcher p = PRI.matcher(line);
                if (p.matches()) {
                    level = applyPriority(Integer.parseInt(p.group(1)), fields);
                    parsed = true;
                }
            }
        }
        fields.put("syslog.protocol", config.protocol);
        LogEvent event = EventParser.build(config.id, line, config.fields, config.json,
                fields, stats, parsed ? level : "INFO", "z-beat");
        try {
            sink.accept(new QueuedEvent(event, null));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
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
}
