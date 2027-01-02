package com.zifang.z.beat.processor;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * 处理器配置编译：把 {@code inputs[].processors} 的 JSON 数组编译成不可变的
 * {@link Processor} 列表；配置错误（未知类型、缺必填项、非法正则/时区）在加载期直接抛错。
 */
public final class ProcessorFactory {

    private ProcessorFactory() {
    }

    public static List<Processor> build(Object raw) {
        if (raw == null) {
            return Collections.emptyList();
        }
        if (!(raw instanceof List)) {
            throw new IllegalArgumentException("processors 必须是数组");
        }
        List<Processor> out = new ArrayList<>();
        int index = 0;
        for (Object item : (List<?>) raw) {
            String where = "processors[" + index + "]";
            if (!(item instanceof Map)) {
                throw new IllegalArgumentException(where + " 必须是对象");
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> m = (Map<String, Object>) item;
            out.add(buildOne(m, where));
            index++;
        }
        return Collections.unmodifiableList(out);
    }

    private static Processor buildOne(Map<String, Object> m, String where) {
        String type = Spec.str(m, "type", "").trim().toLowerCase();
        if (type.isEmpty()) {
            throw new IllegalArgumentException(where + ".type 必填");
        }
        switch (type) {
            case "add_fields": {
                Map<String, String> fields = Spec.stringMap(m.get("fields"), where + ".fields");
                if (fields.isEmpty()) {
                    throw new IllegalArgumentException(where + ".fields 不能为空");
                }
                return new AddFieldsProcessor(fields);
            }
            case "remove_fields": {
                return new RemoveFieldsProcessor(Spec.stringList(m.get("fields"), where + ".fields"));
            }
            case "rename_fields": {
                Map<String, String> mappings = Spec.stringMap(m.get("mappings"), where + ".mappings");
                if (mappings.isEmpty()) {
                    throw new IllegalArgumentException(where + ".mappings 不能为空");
                }
                return new RenameFieldsProcessor(mappings);
            }
            case "replace": {
                List<String> fields = Spec.stringList(m.get("fields"), where + ".fields");
                Pattern p = Spec.pattern(m, "pattern", where);
                String replacement = Spec.str(m, "replacement", "");
                return new ReplaceProcessor(fields, p, replacement);
            }
            case "regex_extract": {
                String field = Spec.str(m, "field", "message").trim();
                if (field.isEmpty()) {
                    throw new IllegalArgumentException(where + ".field 不能为空");
                }
                Pattern p = Spec.pattern(m, "pattern", where);
                String prefix = Spec.str(m, "prefix", "");
                return new RegexExtractProcessor(field, p, prefix);
            }
            case "include_lines":
            case "exclude_lines": {
                List<String> raw = Spec.stringList(m.get("patterns"), where + ".patterns");
                List<Pattern> patterns = new ArrayList<>();
                for (String r : raw) {
                    try {
                        patterns.add(Pattern.compile(r));
                    } catch (RuntimeException e) {
                        throw new IllegalArgumentException(where + ".patterns 非法正则: " + e.getMessage(), e);
                    }
                }
                return new LineFilterProcessor(type, "include_lines".equals(type), patterns);
            }
            case "drop_event": {
                Object when = m.get("when");
                if (when == null) {
                    throw new IllegalArgumentException(where + ".when 必填");
                }
                return new DropEventProcessor(Conditions.parse(when));
            }
            case "timestamp": {
                String field = Spec.str(m, "field", "message").trim();
                if (field.isEmpty()) {
                    throw new IllegalArgumentException(where + ".field 不能为空");
                }
                Pattern p = m.get("pattern") == null ? null : Spec.pattern(m, "pattern", where);
                String format = Spec.str(m, "format", "iso8601").trim();
                String tz = Spec.str(m, "timezone", "").trim();
                ZoneId zone;
                try {
                    zone = tz.isEmpty() ? ZoneId.systemDefault() : ZoneId.of(tz);
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException(where + ".timezone 非法时区: " + tz, e);
                }
                try {
                    return new TimestampProcessor(field, p, format, zone);
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException(where + ".format 非法: " + e.getMessage(), e);
                }
            }
            case "level": {
                String field = Spec.str(m, "field", "level").trim();
                if (field.isEmpty()) {
                    throw new IllegalArgumentException(where + ".field 不能为空");
                }
                Pattern p = m.get("pattern") == null ? null : Spec.pattern(m, "pattern", where);
                return new LevelProcessor(field, p);
            }
            case "add_host_metadata": {
                return new HostMetadataProcessor();
            }
            case "sample": {
                double percent = Spec.doubleVal(m, "percent", 10.0, where);
                String field = Spec.str(m, "field", "").trim();
                try {
                    return new SampleProcessor(percent, field);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException(where + " 非法: " + e.getMessage(), e);
                }
            }
            case "json_decode": {
                String field = Spec.str(m, "field", "message").trim();
                if (field.isEmpty()) {
                    throw new IllegalArgumentException(where + ".field 不能为空");
                }
                return new JsonDecodeProcessor(field,
                        Spec.str(m, "messageKey", ""),
                        Spec.str(m, "levelKey", ""),
                        Spec.str(m, "timestampKey", ""));
            }
            default:
                throw new IllegalArgumentException(where + ".type 不支持: " + type
                        + "（支持 add_fields/remove_fields/rename_fields/replace/regex_extract/"
                        + "include_lines/exclude_lines/drop_event/timestamp/level/add_host_metadata/json_decode/sample）");
        }
    }
}
