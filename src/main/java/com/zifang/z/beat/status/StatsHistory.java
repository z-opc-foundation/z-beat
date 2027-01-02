package com.zifang.z.beat.status;

import com.zifang.z.beat.BeatStats;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 状态口历史时间线：周期性采样全局与每输出计数，供前端观测台绘制吞吐/积压趋势。
 * 固定容量环形队列，内存占用有界。
 */
public final class StatsHistory {

    private final BeatStats stats;
    private final int maxPoints;
    private final ArrayDeque<Map<String, Object>> points = new ArrayDeque<>();

    public StatsHistory(BeatStats stats, int maxPoints) {
        this.stats = stats;
        this.maxPoints = Math.max(1, maxPoints);
    }

    public synchronized void record() {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("t", System.currentTimeMillis());
        p.put("readEvents", stats.readEvents());
        p.put("sentEvents", stats.sentEvents());
        p.put("queueDepth", stats.queueDepth());
        p.put("spoolPending", stats.spoolPending());
        p.put("processorDropped", stats.processorDropped());
        p.put("filteredEvents", stats.filteredEvents());
        Map<String, Object> outs = new LinkedHashMap<>();
        for (Map.Entry<String, BeatStats.OutputCounters> e : stats.outputs().entrySet()) {
            BeatStats.OutputCounters c = e.getValue();
            Map<String, Object> o = new LinkedHashMap<>();
            o.put("sentEvents", c.sentEvents());
            o.put("sendFailures", c.sendFailures());
            o.put("queueDepth", c.queueDepth());
            o.put("spoolPending", c.spoolPending());
            outs.put(e.getKey(), o);
        }
        p.put("outputs", outs);
        points.addLast(p);
        while (points.size() > maxPoints) {
            points.removeFirst();
        }
    }

    public synchronized List<Map<String, Object>> points() {
        return new ArrayList<>(points);
    }

    public synchronized int size() {
        return points.size();
    }
}
