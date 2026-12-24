# 00 · 总体设计

> 口径截至 2026-12-24 `main`（2.0.0）。README 的「能力 / 配置 / 语义边界」是逐条细节的权威位置，本文只讲**架构切分与不变式**。

## 1. 这仓解决什么问题

服务器侧的轻量日志采集代理（Beats 等价物）：常驻进程，多输入持续采集日志，经统一事件管线可靠发送到一个或多个输出端，支持磁盘 spool 缓冲、热重载与远端配置拉取。坐标 `io.github.yuku123:z-beat:2.0.0`，父项目 `z-boot-parent:1.2.6`，产物可执行 fat jar。

## 2. 模块与数据流

```
inputs（log / syslog / journald / exec）
   └─> EventPipeline（有界队列 + 单发送线程）
          ├─> outputs[]（observer 帧协议 AUTH nonce+HMAC-SHA256 / http POST JSON）扇出
          ├─> Spool（磁盘 spool：临时文件 + 原子替换，失败退避重试，恢复后优先回放）
          └─> 位点落盘（批次成功后才推进 ⇒ 至少一次）
```

- **输入**：`log`（glob tail，重启从确认位点续读，多行合并/JSON 字段抽取）、`syslog`（UDP/TCP RFC5424/RFC3164）、`journald`、`exec`（周期执行取 stdout）。
- **输出**：`observer`（z-observer 私有帧协议，配 z-observer/z-olap 消费）、`http`（兼容 `/api/logs/ingest`），兼容旧单 `output` 配置。
- **可靠发送**：批次成功后推进并落盘位点；输出来败指数退避重试；spool 到上限才阻塞采集形成背压，**不静默丢事件**；停机宽限期未发完批次写 spool 下次重放。
- **热重载**：`POST /reload` 或 SIGHUP 仅允许变更 `inputs`；运行期指纹（instanceId/outputs/registry/spool/http）变化拒绝并保持旧配置；远端配置拉取失败回退 last-good 缓存。
- **观测**：本地 HTTP 状态口（默认 `127.0.0.1:5066`）`GET /`、`/stats`、`/health`、`POST /reload`。

## 3. 已知边界

见 README「语义边界」与「自研边界」两节（多行合并/字段抽取/远端配置/热重载已有；采集端插件化与更丰富 parser 为下一步方向）。
