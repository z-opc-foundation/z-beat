package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * 处理器条件表达式（{@code drop_event.when}）。
 *
 * <p>形态：</p>
 * <ul>
 *   <li>组合：{@code {"all":[cond...]}} / {@code {"any":[cond...]}} / {@code {"not":cond}}</li>
 *   <li>叶子：{@code {"field":"level","equals":"DEBUG"}}，算子七选一：
 *       equals / notEquals / contains / startsWith / endsWith / regex / exists</li>
 * </ul>
 */
public final class Conditions {

    @FunctionalInterface
    public interface Condition {
        boolean test(LogEvent event);
    }

    private static final List<String> OPERATORS = List.of(
            "equals", "notEquals", "contains", "startsWith", "endsWith", "regex", "exists");

    private Conditions() {
    }

    public static Condition parse(Object raw) {
        if (!(raw instanceof Map)) {
            throw new IllegalArgumentException("when 必须是条件对象");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> m = (Map<String, Object>) raw;
        if (m.containsKey("all")) {
            List<Condition> parts = parseList(m.get("all"), "all");
            return e -> {
                for (Condition c : parts) {
                    if (!c.test(e)) {
                        return false;
                    }
                }
                return true;
            };
        }
        if (m.containsKey("any")) {
            List<Condition> parts = parseList(m.get("any"), "any");
            return e -> {
                for (Condition c : parts) {
                    if (c.test(e)) {
                        return true;
                    }
                }
                return false;
            };
        }
        if (m.containsKey("not")) {
            Condition inner = parse(m.get("not"));
            return e -> !inner.test(e);
        }
        return parseLeaf(m);
    }

    private static List<Condition> parseList(Object raw, String key) {
        if (!(raw instanceof List) || ((List<?>) raw).isEmpty()) {
            throw new IllegalArgumentException("when." + key + " 必须是非空条件数组");
        }
        List<Condition> out = new ArrayList<>();
        for (Object item : (List<?>) raw) {
            out.add(parse(item));
        }
        return out;
    }

    private static Condition parseLeaf(Map<String, Object> m) {
        Object fieldObj = m.get("field");
        if (!(fieldObj instanceof String) || ((String) fieldObj).trim().isEmpty()) {
            throw new IllegalArgumentException("when 叶子条件必须配置 field");
        }
        String field = ((String) fieldObj).trim();
        List<String> present = new ArrayList<>();
        for (String op : OPERATORS) {
            if (m.containsKey(op)) {
                present.add(op);
            }
        }
        if (present.size() != 1) {
            throw new IllegalArgumentException("when 条件 field=" + field
                    + " 必须且只能配置一个算子(equals/notEquals/contains/startsWith/endsWith/regex/exists)");
        }
        String op = present.get(0);
        Object value = m.get(op);
        switch (op) {
            case "exists": {
                if (!(value instanceof Boolean)) {
                    throw new IllegalArgumentException("when.exists 必须是布尔值");
                }
                boolean want = (Boolean) value;
                return e -> {
                    String v = EventUtil.get(e, field);
                    boolean exists = v != null;
                    return exists == want;
                };
            }
            case "equals": {
                String expect = String.valueOf(value);
                return e -> expect.equals(EventUtil.get(e, field));
            }
            case "notEquals": {
                String expect = String.valueOf(value);
                return e -> !expect.equals(EventUtil.get(e, field));
            }
            case "contains": {
                String expect = String.valueOf(value);
                return e -> {
                    String v = EventUtil.get(e, field);
                    return v != null && v.contains(expect);
                };
            }
            case "startsWith": {
                String expect = String.valueOf(value);
                return e -> {
                    String v = EventUtil.get(e, field);
                    return v != null && v.startsWith(expect);
                };
            }
            case "endsWith": {
                String expect = String.valueOf(value);
                return e -> {
                    String v = EventUtil.get(e, field);
                    return v != null && v.endsWith(expect);
                };
            }
            case "regex": {
                Pattern p;
                try {
                    p = Pattern.compile(String.valueOf(value));
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException("when.regex 非法: " + e.getMessage(), e);
                }
                return e -> {
                    String v = EventUtil.get(e, field);
                    return v != null && p.matcher(v).find();
                };
            }
            default:
                throw new IllegalArgumentException("不支持的 when 算子: " + op);
        }
    }
}
