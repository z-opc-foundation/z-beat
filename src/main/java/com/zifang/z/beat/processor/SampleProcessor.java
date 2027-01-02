package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ThreadLocalRandom;

/**
 * {@code sample}：按百分比采样保留事件（丢弃的事件走占位推进位点）。
 *
 * <p>配置：{@code percent}（0–100，默认 10）。配置 {@code field} 时按该字段值做
 * 确定性分桶（FNV-1a 哈希，跨进程重启结果稳定，适合按 traceId/userId 等键稳定采样）；
 * 不配 {@code field} 时随机采样。</p>
 */
public final class SampleProcessor implements Processor {

    private final double percent;
    private final String field;

    public SampleProcessor(double percent, String field) {
        if (Double.isNaN(percent) || percent < 0.0 || percent > 100.0) {
            throw new IllegalArgumentException("percent 必须在 0–100 之间，收到: " + percent);
        }
        this.percent = percent;
        this.field = field == null || field.trim().isEmpty() ? null : field.trim();
    }

    @Override
    public String type() {
        return "sample";
    }

    @Override
    public LogEvent process(LogEvent event) {
        if (percent >= 100.0) {
            return event;
        }
        if (percent <= 0.0) {
            return null;
        }
        if (field != null) {
            String value = EventUtil.get(event, field);
            if (value == null) {
                value = event.message() == null ? "" : event.message();
            }
            double bucket = ((fnv1a64(value) >>> 11) * 0x1.0p-53) * 100.0;
            return bucket < percent ? event : null;
        }
        return ThreadLocalRandom.current().nextDouble() * 100.0 < percent ? event : null;
    }

    private static long fnv1a64(String s) {
        long hash = 0xcbf29ce484222325L;
        for (byte b : s.getBytes(StandardCharsets.UTF_8)) {
            hash ^= (b & 0xffL);
            hash *= 0x100000001b3L;
        }
        return hash;
    }
}
