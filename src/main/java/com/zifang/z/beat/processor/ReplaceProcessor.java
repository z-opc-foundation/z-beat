package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * {@code replace}：对指定字段/属性做正则替换（脱敏、归一化路径、清掉噪声前缀）。
 *
 * <p>配置：{@code {"type":"replace","fields":["message"],"pattern":"token=\\S+","replacement":"token=***"}}。
 * replacement 支持 {@code $1} 反向引用；字段不存在时跳过。</p>
 */
public final class ReplaceProcessor implements Processor {

    private final List<String> fields;
    private final Pattern pattern;
    private final String replacement;

    public ReplaceProcessor(List<String> fields, Pattern pattern, String replacement) {
        this.fields = List.copyOf(fields);
        this.pattern = pattern;
        this.replacement = replacement;
    }

    @Override
    public String type() {
        return "replace";
    }

    @Override
    public LogEvent process(LogEvent event) {
        LogEvent current = event;
        Map<String, String> mutable = null;
        for (String name : fields) {
            String value = EventUtil.get(current, name);
            if (value == null) {
                continue;
            }
            String replaced = pattern.matcher(value).replaceAll(replacement);
            if (replaced.equals(value)) {
                continue;
            }
            if (EventUtil.isAttribute(name)) {
                current = EventUtil.withAttribute(current, name, replaced);
            } else {
                if (mutable == null) {
                    mutable = EventUtil.mutableFields(current);
                }
                mutable.put(name, replaced);
            }
        }
        if (mutable != null) {
            current = EventUtil.withFields(current, mutable);
        }
        return current;
    }
}
