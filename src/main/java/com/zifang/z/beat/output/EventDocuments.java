package com.zifang.z.beat.output;

import com.zifang.util.json.JsonUtil;
import com.zifang.z.observer.core.model.LogEvent;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 把 LogEvent 转成面向检索/文件落地的扁平文档（z-search bulk、file 输出共用）：
 * 扩展字段平铺在根上，标准属性（message/level/logger/thread/traceId/spanId/@timestamp）覆盖同名键。
 */
public final class EventDocuments {

    private EventDocuments() {
    }

    public static Map<String, Object> toMap(LogEvent e) {
        Map<String, Object> doc = new LinkedHashMap<>();
        if (e.fields() != null) {
            for (Map.Entry<String, String> f : e.fields().entrySet()) {
                if (f.getKey() != null) {
                    doc.put(f.getKey(), f.getValue());
                }
            }
        }
        doc.put("message", e.message() == null ? "" : e.message());
        if (e.level() != null) {
            doc.put("level", e.level());
        }
        if (e.logger() != null) {
            doc.put("logger", e.logger());
        }
        if (e.thread() != null) {
            doc.put("thread", e.thread());
        }
        if (e.traceId() != null) {
            doc.put("traceId", e.traceId());
        }
        if (e.spanId() != null) {
            doc.put("spanId", e.spanId());
        }
        doc.put("timestampMillis", e.timestampMillis());
        doc.put("@timestamp", Instant.ofEpochMilli(e.timestampMillis()).toString());
        if (e.throwable() != null) {
            try {
                doc.put("throwable", JsonUtil.toJson(e.throwable()));
            } catch (RuntimeException ignored) {
                // 序列化失败不影响主体字段
            }
        }
        return doc;
    }
}
