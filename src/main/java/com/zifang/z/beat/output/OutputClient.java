package com.zifang.z.beat.output;

import com.zifang.z.observer.core.model.LogBatch;

import java.io.Closeable;
import java.io.IOException;

/** 输出承载统一接口：z-observer 帧协议、HTTP 接收端等实现同一套发送语义。 */
public interface OutputClient extends Closeable {

    String name();

    void sendLogs(LogBatch batch) throws IOException;

    void sendHeartbeat(String instanceId) throws IOException;

    @Override
    void close();
}
