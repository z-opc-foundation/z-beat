package com.zifang.z.beat.input;

/** 输入源统一生命周期：文件 tail、syslog 监听、exec/journald 进程采集都实现它。 */
public interface LogSource {
    String id();

    void start();

    void stop();
}
