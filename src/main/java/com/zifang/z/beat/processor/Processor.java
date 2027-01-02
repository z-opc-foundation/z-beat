package com.zifang.z.beat.processor;

import com.zifang.z.observer.core.model.LogEvent;

/**
 * 事件处理器：对单条日志做字段增删、正则抽取、级别/时间归一化或条件丢弃。
 *
 * <p>实现必须无状态且线程安全（同一条链会被多个输入线程共享）；
 * {@link #process(LogEvent)} 返回 {@code null} 表示丢弃该事件。</p>
 */
public interface Processor {

    /** 处理器类型名（配置里的 type）。 */
    String type();

    LogEvent process(LogEvent event);
}
