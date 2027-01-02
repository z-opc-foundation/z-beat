# 00 · 总体设计

> 口径截至 2027-01-02 `main`（3.2.0）。README 的「能力 / 配置 / 语义边界」是逐条细节的权威位置，本文只讲**架构切分与不变式**。

## 1. 这仓解决什么问题

服务器侧的轻量日志采集代理（Beats 等价物）：常驻进程，多输入持续采集日志，经可配置处理器链后按输出独立可靠发送到一个或多个输出端，支持磁盘 spool 缓冲、热重载与远端配置拉取。坐标 `io.github.yuku123:z-beat:3.2.0`，父项目 `z-boot-parent:1.2.6`，产物可执行 fat jar。

## 2. 模块与数据流

```
inputs（log / syslog / journald / exec / http）
   └─> ProcessingSink（每输入独立 ProcessorChain + BeatStats）
          ├─ 处理器丢弃 → 占位事件（dropped=true，不投递但随批次推进位点）
          └─> EventPipeline（扇出协调：先对全部输出非阻塞 tryAccept，再对满的阻塞）
                 └─> OutputWorker × N（每输出独立 ArrayBlockingQueue / 发送线程 / 退避 / Spool 子目录）
                        ├─> observer / http / search / file
                        ├─> 成功：recordSent + 每输出游标 apply（FileRegistry v2）
                        └─> 失败：重试 + 落该输出 Spool；恢复后优先回放
```

- **输入**：`log`（glob tail，`text/cri/docker-json`，多行/JSON，重启续读，`ignoreOlderMs` 跳旧文件、`cleanInactiveMs` 清位点）、
  `syslog`（UDP/TCP/TLS，`auto/newline/octet-counting` 分帧，RFC5424 含 SD / RFC3164）、
  `journald`（默认 journalctl + 游标 `--after-cursor` / `since`）、`exec`（周期执行取 stdout）、
  `http`（内嵌 HTTP/HTTPS 接收端，Bearer/`X-Beat-Token`，文本/NDJSON/JSON）。
- **处理器链**：每输入 `processors[]`，13 类（字段改写 / 过滤 / 时间与级别归一化 / 主机元数据 / JSON 解码 / 采样），
  配置加载期编译并校验正则、时区、条件表达式。
- **输出**：`observer`（z-observer 私有帧协议）、`http`（POST JSON，gzip/自定义认证头）、
  `search`（z-search/ES `_bulk` NDJSON）、`file`（NDJSON 追加）；多输出扇出、每输出独立故障域；
  输出可按 `inputs` 白名单 + `when` 条件路由，路由排除的文件事件以占位推进该输出游标；仍兼容旧配置单个 `output` 对象。
- **可靠发送**：批次成功后各输出独立确认并推进各自游标；文件有效续读位点 = `max(floor, min(各输出已确认位点))`；
  输出失败指数退避重试，spool 落在 `<spool.path>/<outputId>`，达到上限才阻塞采集形成背压，**不静默丢事件**；
  停机宽限期（`queue.stopFlushTimeoutMs`）内未发完的批次各自写 spool，下次启动重放。
- **配置**：`${VAR}` / `${VAR:-default}` 环境变量展开，密钥只从环境变量/文件读取；加载期严格校验。
- **热重载**：`POST /reload` 或 SIGHUP 仅允许变更 `inputs`；运行期指纹（instanceId/outputs/registry/spool/queue/http）
  变化拒绝并保持旧配置；远端配置拉取失败回退 last-good 缓存。
- **观测**：本地 HTTP 状态口（默认 `127.0.0.1:5066`）`GET /`、`/stats`（全局 + 每输出 + 每输入明细）、
  `/health`（up/degraded + 每输出健康）、`/metrics`（Prometheus 文本 0.0.4，含 `input`/`output` 维度）、
  `/config`（脱敏摘要）、`/history`（每 2s 采样的环形时间线，300 点）、`POST /reload`；
  内置前端观测台 `GET /ui`：`StatusHttpServer` 直接吐出自包含 `dashboard.html`（全部 CSS/JS 内嵌，
  不依赖外部资源），前端定时轮询 `/stats`、`/health`、`/history` 渲染 KPI、吞吐曲线、输出通道卡片与输入源表格，
  并提供热重载与配置查看入口；观测层只读，不参与采集主链路。

## 3. 不变式

1. **不静默丢事件**：只有超帧上限的单条事件（计入 `droppedEvents`）、处理器显式丢弃（计入 `processorDropped`）与路由排除（计入 `filteredEvents`）会不投递；除超帧外均以占位推进位点。
2. **至少一次**：每个输出只有在自己的批次成功后才会推进自己的游标；失败只重试并盘存该输出，不影响其它输出的确认。
3. **故障域隔离**：任一输出慢/挂只阻塞自己（及其 spool 满后的背压），不会让健康输出重复收批或停止工作。
4. **配置不落明文密钥**：配置里只写环境变量名或文件路径；`/config` 只输出脱敏来源摘要。

## 4. 已知边界

见 README「语义边界」与「自研边界」两节，以及 [`01-capability-matrix.md`](./01-capability-matrix.md) 的对标矩阵。
