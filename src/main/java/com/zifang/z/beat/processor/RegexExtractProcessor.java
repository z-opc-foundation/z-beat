package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * {@code regex_extract}：用带命名分组的正则从文本字段抽取字段。
 *
 * <p>配置：{@code {"type":"regex_extract","field":"message","pattern":"user=(?<user>\\w+)","prefix":""}}。
 * 每个命名分组写成一个字段（{@code prefix + 分组名}）；不匹配时事件原样保留。</p>
 */
public final class RegexExtractProcessor implements Processor {

    private final String field;
    private final Pattern pattern;
    private final String prefix;
    private final String[] groups;

    public RegexExtractProcessor(String field, Pattern pattern, String prefix) {
        this.field = field;
        this.pattern = pattern;
        this.prefix = prefix == null ? "" : prefix;
        this.groups = namedGroups(pattern);
        if (groups.length == 0) {
            throw new IllegalArgumentException("regex_extract.pattern 必须包含至少一个命名分组 (?<name>...)");
        }
    }

    private static String[] namedGroups(Pattern p) {
        // Java 没有公开命名分组列表：扫描 pattern 源码里的 (?<name> 片段
        Matcher m = Pattern.compile("\\(\\?<([a-zA-Z][a-zA-Z0-9]*)>").matcher(p.pattern());
        java.util.List<String> names = new java.util.ArrayList<>();
        while (m.find()) {
            names.add(m.group(1));
        }
        return names.toArray(new String[0]);
    }

    @Override
    public String type() {
        return "regex_extract";
    }

    @Override
    public LogEvent process(LogEvent event) {
        String text = EventUtil.get(event, field);
        if (text == null) {
            return event;
        }
        Matcher matcher = pattern.matcher(text);
        if (!matcher.find()) {
            return event;
        }
        Map<String, String> fields = new LinkedHashMap<>(event.fields());
        boolean any = false;
        for (String name : groups) {
            String value = matcher.group(name);
            if (value != null) {
                fields.put(prefix + name, value);
                any = true;
            }
        }
        return any ? EventUtil.withFields(event, fields) : event;
    }
}
