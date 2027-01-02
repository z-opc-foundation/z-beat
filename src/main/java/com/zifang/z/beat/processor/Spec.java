package com.zifang.z.beat.processor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** 处理器配置读取的公共小工具（类型校验 + 明确报错）。 */
final class Spec {

    private Spec() {
    }

    static String str(Map<String, Object> m, String key, String fallback) {
        Object v = m.get(key);
        if (v == null) {
            return fallback;
        }
        return String.valueOf(v);
    }

    static String requiredStr(Map<String, Object> m, String key, String where) {
        String s = str(m, key, "").trim();
        if (s.isEmpty()) {
            throw new IllegalArgumentException(where + "." + key + " 必填");
        }
        return s;
    }

    static Pattern pattern(Map<String, Object> m, String key, String where) {
        String raw = requiredStr(m, key, where);
        try {
            return Pattern.compile(raw);
        } catch (PatternSyntaxException e) {
            throw new IllegalArgumentException(where + "." + key + " 非法正则: " + e.getMessage(), e);
        }
    }

    static List<String> stringList(Object raw, String where) {
        if (!(raw instanceof List) || ((List<?>) raw).isEmpty()) {
            throw new IllegalArgumentException(where + " 必须是非空字符串数组");
        }
        List<String> out = new ArrayList<>();
        for (Object o : (List<?>) raw) {
            if (o == null || String.valueOf(o).trim().isEmpty()) {
                throw new IllegalArgumentException(where + " 元素必须是非空字符串");
            }
            out.add(String.valueOf(o));
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    static Map<String, String> stringMap(Object raw, String where) {
        if (!(raw instanceof Map)) {
            throw new IllegalArgumentException(where + " 必须是对象");
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : ((Map<?, ?>) raw).entrySet()) {
            if (e.getKey() == null || e.getValue() == null) {
                continue;
            }
            out.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
        }
        return Collections.unmodifiableMap(out);
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> map(Object raw, String where) {
        if (!(raw instanceof Map)) {
            throw new IllegalArgumentException(where + " 必须是对象");
        }
        return (Map<String, Object>) raw;
    }

    static int positiveInt(Map<String, Object> m, String key, int fallback, String where) {
        long v = longVal(m, key, fallback, where);
        if (v <= 0) {
            throw new IllegalArgumentException(where + "." + key + " 必须为正整数，收到: " + v);
        }
        return (int) v;
    }

    static long nonNegativeLong(Map<String, Object> m, String key, long fallback, String where) {
        long v = longVal(m, key, fallback, where);
        if (v < 0) {
            throw new IllegalArgumentException(where + "." + key + " 不能为负，收到: " + v);
        }
        return v;
    }

    static double doubleVal(Map<String, Object> m, String key, double fallback, String where) {
        Object v = m.get(key);
        if (v == null) {
            return fallback;
        }
        if (v instanceof Number) {
            return ((Number) v).doubleValue();
        }
        try {
            return Double.parseDouble(String.valueOf(v).trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(where + "." + key + " 必须是数字，收到: " + v);
        }
    }

    private static long longVal(Map<String, Object> m, String key, long fallback, String where) {
        Object v = m.get(key);
        if (v == null) {
            return fallback;
        }
        if (v instanceof Number) {
            return ((Number) v).longValue();
        }
        try {
            return Long.parseLong(String.valueOf(v).trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(where + "." + key + " 必须是整数，收到: " + v);
        }
    }
}
