package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * {@code add_host_metadata}：补充主机维度字段（host.name / host.ip / host.os / host.arch）。
 * 已存在的同名字段不覆盖。主机信息在首次使用时探测一次，之后复用。
 */
public final class HostMetadataProcessor implements Processor {

    private static volatile Map<String, String> cached;

    @Override
    public String type() {
        return "add_host_metadata";
    }

    @Override
    public LogEvent process(LogEvent event) {
        Map<String, String> meta = metadata();
        Map<String, String> fields = null;
        for (Map.Entry<String, String> e : meta.entrySet()) {
            if (e.getValue() == null || e.getValue().isEmpty() || event.fields().containsKey(e.getKey())) {
                continue;
            }
            if (fields == null) {
                fields = EventUtil.mutableFields(event);
            }
            fields.put(e.getKey(), e.getValue());
        }
        return fields == null ? event : EventUtil.withFields(event, fields);
    }

    private static Map<String, String> metadata() {
        Map<String, String> m = cached;
        if (m != null) {
            return m;
        }
        Map<String, String> built = new LinkedHashMap<>();
        built.put("host.name", probeHostname());
        built.put("host.ip", probeIp());
        built.put("host.os", System.getProperty("os.name", ""));
        built.put("host.arch", System.getProperty("os.arch", ""));
        built.values().removeIf(v -> v == null || v.isEmpty());
        m = Collections.unmodifiableMap(built);
        cached = m;
        return m;
    }

    private static String probeHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            String env = System.getenv("HOSTNAME");
            return env == null ? "localhost" : env;
        }
    }

    private static String probeIp() {
        try {
            Enumeration<NetworkInterface> nics = NetworkInterface.getNetworkInterfaces();
            while (nics != null && nics.hasMoreElements()) {
                NetworkInterface nic = nics.nextElement();
                if (!nic.isUp() || nic.isLoopback()) {
                    continue;
                }
                Enumeration<InetAddress> addrs = nic.getInetAddresses();
                while (addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        return addr.getHostAddress();
                    }
                }
            }
        } catch (Exception ignored) {
            // 探测失败留空
        }
        return null;
    }
}
