package com.zifang.z.beat.registry;

/** 一条（或一组多行）日志事件对应的文件位点：发送成功后据此推进 registry。 */
public final class Checkpoint {

    public final String path;
    public final String fileKey;
    public final long offset;

    public Checkpoint(String path, String fileKey, long offset) {
        this.path = path;
        this.fileKey = fileKey;
        this.offset = Math.max(0L, offset);
    }
}
