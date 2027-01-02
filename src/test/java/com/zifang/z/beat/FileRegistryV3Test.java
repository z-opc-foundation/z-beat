package com.zifang.z.beat;

import com.zifang.z.beat.registry.FileRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 登记簿 3.0：每输出独立游标取最小值作为续读起点、floor、journald 游标、v1 迁移。 */
class FileRegistryV3Test {

    @TempDir
    Path dir;

    @Test
    void 多输出游标独立确认续读取最小值并可持久化恢复() throws Exception {
        Path file = dir.resolve("registry.json");
        FileRegistry reg = new FileRegistry(file);
        String path = "/var/log/a.log";
        reg.apply("observer-0", path, "k1", 100);
        reg.apply("http-1", path, "k1", 50);
        assertEquals(50, reg.offsetFor(path, "k1"));
        assertEquals(50, reg.entry(path).offset);
        assertTrue(reg.isAcked("observer-0", path, "k1", 100));
        assertTrue(reg.isAcked("observer-0", path, "k1", 80));
        assertFalse(reg.isAcked("observer-0", path, "k1", 101));
        assertFalse(reg.isAcked("http-1", path, "k1", 60));
        // 健康输出先确认到 100，落后输出不动 → 续读仍从落后者的 50 起
        reg.apply("observer-0", path, "k1", 150);
        assertEquals(50, reg.offsetFor(path, "k1"));
        // 落后输出补上后推进
        reg.apply("http-1", path, "k1", 120);
        assertEquals(120, reg.offsetFor(path, "k1"));
        // 回退写入不回退位点
        reg.apply("http-1", path, "k1", 90);
        assertEquals(120, reg.offsetFor(path, "k1"));
        // 新输出接入（无游标）：不被旧游标卡住，从其它输出的最小值开始
        assertEquals(120, reg.offsetFor(path, "k1"));
        // journald 游标
        reg.setCursor("jd", "cursor-1");
        reg.save();

        FileRegistry reloaded = new FileRegistry(file);
        assertEquals(120, reloaded.offsetFor(path, "k1"));
        assertTrue(reloaded.isAcked("observer-0", path, "k1", 150));
        assertFalse(reloaded.isAcked("http-1", path, "k1", 121));
        assertEquals("cursor-1", reloaded.cursor("jd"));
        assertEquals("k1", reloaded.entry(path).fileKey);
    }

    @Test
    void floor跳过历史内容且轮转重置() {
        FileRegistry reg = new FileRegistry(null);
        String path = "/var/log/old.log";
        reg.advanceFloor(path, "k1", 4096);
        assertEquals(4096, reg.offsetFor(path, "k1"));
        reg.apply("out-0", path, "k1", 5000);
        assertEquals(5000, reg.offsetFor(path, "k1"));
        // 文件被轮转（fileKey 变化）：新文件从头读
        assertEquals(0, reg.offsetFor(path, "k2"));
        reg.apply("out-0", path, "k2", 10);
        assertEquals(10, reg.offsetFor(path, "k2"));
        assertFalse(reg.isAcked("out-0", path, "k2", 11));
        // 截断归零
        reg.reset(path, "k2");
        assertEquals(0, reg.offsetFor(path, "k2"));
    }

    @Test
    void 兼容v1旧登记簿并在新游标确认后自然推进() throws Exception {
        Path file = dir.resolve("registry-v1.json");
        String path = "/var/log/legacy.log";
        Files.writeString(file, "{\"files\":{\"" + path + "\":{\"fileKey\":\"old\",\"offset\":42}}}");
        FileRegistry reg = new FileRegistry(file);
        assertEquals(42, reg.offsetFor(path, "old"));
        assertEquals(42, reg.entry(path).offset);
        // 旧单游标写法仍可用
        reg.apply(path, "old", 60);
        assertEquals(60, reg.offsetFor(path, "old"));
        // 新输出游标确认后正常推进，不会被旧 floor 卡死
        reg.apply("observer-0", path, "old", 80);
        assertEquals(80, reg.offsetFor(path, "old"));
        reg.save();
        assertTrue(Files.readString(file).contains("\"observer-0\""));
    }

    @Test
    void 损坏的位点文件按空位点启动不抛错() throws Exception {
        Path file = dir.resolve("broken.json");
        Files.writeString(file, "{not-json");
        FileRegistry reg = new FileRegistry(file);
        assertNotNull(reg);
        assertEquals(0, reg.offsetFor("/x", "k"));
    }
}
