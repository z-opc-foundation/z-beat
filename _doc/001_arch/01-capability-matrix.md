# 01 · 能力矩阵（对标 Filebeat / Fluent Bit / Vector）

> 口径：2027-01-02，`z-beat 3.2.0`。✅ 已实现；◐ 部分覆盖；— 未内置（见「未做与理由」）。

## 1. 采集输入（Sources）

| 能力 | Filebeat | Fluent Bit | Vector | z-beat 3.2 | 落地说明 |
|---|---|---|---|---|---|
| 文件 tail / 轮转 / 截断 | ✅ | ✅ | ✅ | ✅ | `log` 输入：glob/`**`、fileKey 轮转、size<位点归零、半行冲刷 |
| 容器行格式（CRI / docker-json） | ✅ | ✅ | ✅ | ✅ | `format: cri / docker-json` |
| 首次发现旧文件跳读 | ✅ | ✅ | ✅ | ✅ | `ignoreOlderMs`（抬到文件尾，`registry.advanceFloor`） |
| 静默/消失文件位点清理 | ✅ | ✅ | ✅ | ✅ | `cleanInactiveMs` |
| syslog UDP/TCP + RFC5424/3164 | ✅ | ✅ | ✅ | ✅ | 结构化数据 `syslog.sd.<id>.<key>`、时间戳还原、PRI 兜底 |
| syslog over TLS（RFC5425）/ mTLS | ✅ | ✅ | ✅ | ✅ | `protocol: tls`、`tls.clientAuth` |
| syslog 分帧 auto / octet-counting | — | ✅ | ✅ | ✅ | `framing: auto/newline/octet-counting` |
| journald + 游标续读 | ✅(systemd) | 部分 | ✅ | ✅ | 默认 `journalctl -f -o json` + `--after-cursor` / `since` |
| exec / 周期命令 | — | ✅ | ✅ | ✅ | `exec` 输入 `intervalMs` |
| HTTP 推送接收 | ✅ | ✅ | ✅ | ✅ | `http` 输入：token、文本/NDJSON/JSON、`maxBodyBytes`、HTTPS/mTLS |
| Windows Event Log | ✅ | ✅ | ✅ | — | Linux 生态优先，JNA/WinAPI 依赖重 |
| Kafka / MQ / Redis 输入 | ✅ | ✅ | ✅ | — | 有 z-mq 后可补 |
| K8s 元数据自动 enrich | ✅ | ✅ | ✅ | — | 需 K8s API watch，当前可用 `fields` 静态标注 |

## 2. 处理与解析（Processors）

| 能力 | Filebeat | Fluent Bit | Vector | z-beat 3.2 | 落地说明 |
|---|---|---|---|---|---|
| 条件过滤 / 丢弃 | ✅ | ✅ | ✅ | ✅ | `drop_event` + `when`（all/any/not，7 算子） |
| include/exclude 行 | ✅ | ✅ | ✅ | ✅ | `include_lines` / `exclude_lines` |
| 字段增删改 / 重命名 | ✅ | ✅ | ✅ | ✅ | `add_fields` / `remove_fields` / `rename_fields` |
| 正则抽取 / 替换 | ✅ | ✅ | ✅ | ✅ | `regex_extract` / `replace` |
| JSON 解码 | ✅ | ✅ | ✅ | ✅ | `json_decode`（输入级 `json` 选项仍保留） |
| 时间解析（ISO/epoch/自定义+时区） | ✅ | ✅ | ✅ | ✅ | `timestamp`（默认自动抓 ISO 串） |
| 级别归一化 | ✅ | ✅ | ✅ | ✅ | `level`（WARNING/ERR/CRITICAL/PANIC 别名收敛） |
| 主机元数据 | ✅ | ✅ | ✅ | ✅ | `add_host_metadata` |
| Grok / Dissect 模板 | ✅ | ✅ | ✅ | — | Java 生态可后续加；正则命名分组已覆盖主要场景 |
| 多行合并 | ✅ | ✅ | ✅ | ✅ | 输入级 `multiline` |
| 脱敏 / 删除敏感字段 | ✅ | ✅ | ✅ | — | 可用 `replace` + `remove_fields` 组合近似 |
| 采样 / 限流 | ✅ | ✅ | ✅ | ◐ | `sample`（百分比 + 字段确定性分桶）；限流未做 |

## 3. 输出与可靠性（Sinks & Delivery）

| 能力 | Filebeat | Fluent Bit | Vector | z-beat 3.2 | 落地说明 |
|---|---|---|---|---|---|
| 输出端插件 | ✅ | ✅ | ✅ | ◐ | `observer` / `http` / `search(_bulk)` / `file`；Kafka/z-mq 未内置 |
| 多输出扇出 | ✅ | ✅ | ✅ | ✅ | `outputs[]`；故障域隔离（独立队列/线程/退避/spool） |
| 背压（有界队列） | ✅ | ✅ | ✅ | ✅ | 每输出 `queue.capacity`，spool 满才阻塞采集 |
| 磁盘缓冲 + 回放 | ✅ | ✅ | ✅ | ✅ | 每输出 `<spool.path>/<outputId>`，原子替换、恢复优先回放 |
| 至少一次交付 | ✅ | ✅ | ✅ | ✅ | 每输出独立游标，有效位点 = max(floor, min(各输出游标)) |
| 停机冲刷宽限期 | ✅ | ✅ | ✅ | ✅ | `queue.stopFlushTimeoutMs`，超时落 spool |
| gzip 压缩 | ✅ | ✅ | ✅ | ✅ | `compression: gzip` |
| 输出 TLS / mTLS | ✅ | ✅ | ✅ | ✅ | observer SSLSocket / https HttpClient |
| 输出间路由 / 条件分流 | ✅ | ✅ | ✅ | ✅ | `outputs[].inputs` 白名单 + `outputs[].when` 条件；按输出独立过滤并占位推进位点 |
| 批量聚合 / 编码转换 | ✅ | ✅ | ✅ | ✅ | NDJSON（search/file）/ JSON 批次（http/observer） |
| 死信队列 | ✅ | ✅ | ✅ | — | spool 相当于持久缓冲；无单独 DLQ 语义 |

## 4. 运维面（Operate）

| 能力 | Filebeat | Fluent Bit | Vector | z-beat 3.2 | 落地说明 |
|---|---|---|---|---|---|
| 配置校验（`-t`） | ✅ | ✅ | ✅ | ✅ | 加载期严格校验 + 摘要输出 |
| 热重载（inputs） | ✅ | ✅ | ✅ | ✅ | SIGHUP / `POST /reload`，运行期指纹变更拒绝 |
| 远端配置拉取 | ✅ | — | ✅ | ✅ | `remoteConfig` 轮询 + last-good 缓存 |
| 环境变量插值 | ✅ | ✅ | ✅ | ✅ | `${VAR}` / `${VAR:-default}` |
| 密钥外置 | ✅ | ✅ | ✅ | ✅ | `authTokenEnv/authTokenFile`、口令仅 env/系统属性 |
| 健康检查 | ✅ | ✅ | ✅ | ✅ | `/health` up/degraded + 每输出明细 |
| 指标导出 | ✅ | ✅ | ✅ | ✅ | `/metrics` Prometheus 文本（全局 + 每输出 + 每输入标签） |
| 脱敏配置摘要 | — | — | ✅ | ✅ | `/config` |
| 前端观测台（内置页面） | 部分（Kibana） | 部分 | 部分（API/Tap） | ✅ | `GET /ui` 自包含单页（零外部资源）：KPI、吞吐曲线、输出通道卡片、输入源表格、热重载与配置弹窗 |
| 历史时间线 / 趋势采样 | — | — | ✅ | ✅ | `/history` 每 2s 采样、环形 300 点（约 10 分钟），含全局与每输出计数 |
| 按输入维度统计 | 部分 | ✅ | ✅ | ✅ | `/stats.inputs` + Prometheus `z_beat_input_events_{received,dropped}_total{input}` |
| 服务化（systemd） | ✅ | ✅ | ✅ | ✅ | `deploy/z-beat.service` |

## 5. 判定依据与未做项理由

- **对标基准**：Filebeat（Elastic Beats 文件/容器采集与 spool/registry 模型）、Fluent Bit（C 轻量采集：多输入、过滤、多输出、TLS/分帧）、
  Vector（Rust 高吞吐：拓扑式 source->transform->sink、可观测性）。
- z-beat 的定位是 **z-opc-foundation 组织内的轻量 Java 采集代理**：零 Spring/Netty，依赖只有 `z-observer-core` 与 `z-util-parser-json`，
  因此优先补齐「采集 → 处理 → 可靠多输出 → 观测」主链路，以及组织内已有消费端（`z-observer` 帧协议、`z-search` 的 ES 风格 `_bulk`）。
- **未做项（Kafka/MQ 输出、Windows Event Log、K8s watch、grok/dissect、限流/去重、DLQ）** 不阻塞现有主链路；
  其中 Kafka/z-mq 输出需要先确定组织内消息队列客户端坐标，grok 需要引入额外模板库依赖，均留作后续版本。
- **3.2.0 增补**：前端观测台（`/ui`）、历史时间线（`/history`）、按输入统计（`/stats.inputs` + Prometheus 输入标签）。
  观测台刻意保持单文件内嵌（无 CDN/无构建链），由状态口直接托管，满足内网离线环境直接打开即可观测。
