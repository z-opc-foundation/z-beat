# z-beat 日志采集代理

服务器侧的轻量采集代理（Beats 等价物）：常驻进程，多种输入持续采集日志，
经过统一事件管线可靠发送到一个或多个输出端，支持磁盘 spool 缓冲、热重载与远端配置拉取。

## 基本信息

| 项 | 值 |
|---|---|
| 父项目 | `io.github.yuku123:z-boot-parent:1.2.6` |
| 本仓坐标 | `io.github.yuku123:z-beat:2.0.0` |
| 产物 | 可执行 fat jar `target/z-beat.jar`（`java -jar target/z-beat.jar -c z-beat.json`） |
| 依赖 | `z-observer-core`（帧协议/鉴权/日志模型）、`z-util-parser-json`；无 Spring、无 Netty |

## 能力

- **输入（`inputs[].type`）**
  - `log`：按 glob 持续 tail 文件（支持 `*`、`?`、`**` 递归、多路径），只发完整行，
    重启从确认位点续读；可选多行合并与 JSON 日志字段抽取。
  - `syslog`：UDP/TCP 监听，解析 RFC5424 / RFC3164（含 PRI、主机、应用、pid、时间戳、facility/severity）。
  - `journald`：跟随 `journalctl -f -o json`（命令可覆盖），映射 `MESSAGE`/`PRIORITY`/`__REALTIME_TIMESTAMP` 等字段。
  - `exec`：按 `intervalMs` 周期执行命令，采集 stdout 每行（可配 JSON 解析与字段）。
- **输出（`outputs[]`，多输出扇出）**
  - `observer`：z-observer 私有帧协议（`AUTH` nonce + HMAC-SHA256，`LOG_BATCH` + `HEARTBEAT`）；
  - `http`：HTTP POST JSON（兼容 `/api/logs/ingest`），支持 Bearer token / 自定义认证头；
  - 兼容旧配置里单个 `output` 对象。
- **可靠发送与磁盘 spool**
  - 有界队列 + 单发送线程；批次成功后才推进并落盘位点（至少一次）；
  - 输出失败时指数退避重试，队列数据持续落盘到 spool 目录（临时文件 + 原子替换），
    输出恢复后优先回放 spool；spool 达到上限才阻塞采集形成背压，不静默丢事件；
  - 停机宽限期内未发完的批次写入 spool，下次启动重放。
- **轮转/截断**：`fileKey` 变化先冲旧文件尾巴再读新文件；`size < 位点` 归零重读。
- **热重载与远端配置**
  - `POST /status 口 /reload` 或 `SIGHUP` 重新加载本地配置文件（仅允许变更 `inputs`；
    运行期指纹（instanceId / outputs / registry / spool / http）变化会被拒绝并保持旧配置）；
  - `remoteConfig.url` 定期拉取远端配置 JSON，成功后更新本地缓存；拉取失败回退最近一次
    落盘的 last-good 缓存。
- **可观测**：本地 HTTP 状态口（默认 `127.0.0.1:5066`）提供 `GET /`、`GET /stats`、
  `GET /health`，以及 `POST /reload`。

## 配置

完整样例见 [`z-beat.json.example`](./z-beat.json.example)。最小配置：

```json
{
  "instanceId": "web-01",
  "output": {
    "host": "127.0.0.1",
    "port": 14300,
    "authTokenEnv": "Z_BEAT_COLLECTOR_TOKEN"
  },
  "registry": { "path": "data/registry.json" },
  "http": { "enabled": true, "host": "127.0.0.1", "port": 5066 },
  "inputs": [
    {
      "type": "log",
      "id": "app-logs",
      "paths": ["/var/log/app/*.log"],
      "fields": { "service": "app" }
    }
  ]
}
```

| 配置 | 默认 | 说明 |
|---|---|---|
| `instanceId` | 主机名 | 上报批次与心跳里的实例标识 |
| `output` / `outputs` | 必填 | 单输出兼容字段 / 多输出数组 |
| `outputs[].type` | 由字段推断 | `observer`（有 host/port）或 `http`（有 url） |
| `outputs[].host` / `port` | 必填 / `14300` | observer 收端采集口 |
| `outputs[].url` | 必填（http） | HTTP 输出地址，如 `http://127.0.0.1:8080/api/logs/ingest` |
| `outputs[].authTokenEnv` | `Z_BEAT_COLLECTOR_TOKEN` | 共享密钥/令牌所在环境变量（兼容同名 JVM 系统属性；空串=不用环境变量） |
| `outputs[].authTokenFile` | 空 | 密钥文件（去首尾空白）；与 env 二选一，env 优先 |
| `outputs[].authHeader` | `Authorization` | HTTP 输出认证头名，值为 `Bearer <token>` |
| `outputs[].headers` | `{}` | HTTP 输出附加请求头 |
| `outputs[].batchSize` | `512` | 单批最多事件数 |
| `outputs[].flushIntervalMs` | `1000` | 无新数据时最长攒批等待 |
| `outputs[].maxBatchBytes` | `1048576` | 单批估算字节预算（硬上限受帧体 4MB 约束） |
| `outputs[].retryBackoffMs` / `maxRetryBackoffMs` | `500` / `30000` | 失败重试退避 |
| `outputs[].heartbeatIntervalMs` | `10000` | 心跳间隔 |
| `outputs[].tls.enabled` | observer `false`；https URL `true` | 启用 TLS 配置（自制信任库/客户端证书） |
| `outputs[].tls.truststore` / `truststoreType` | 空 / `PKCS12` | 信任库路径与类型；空 = JVM 默认信任库 |
| `outputs[].tls.truststorePasswordEnv` | `Z_BEAT_TLS_TRUSTSTORE_PASSWORD` | 信任库口令所在环境变量（兼容同名 JVM 系统属性） |
| `outputs[].tls.keystore` / `keystoreType` | 空 / `PKCS12` | 客户端证书库（配了即 mTLS） |
| `outputs[].tls.keystorePasswordEnv` | `Z_BEAT_TLS_KEYSTORE_PASSWORD` | 客户端证书库口令所在环境变量 |
| `registry.path` | `data/registry.json` | 文件位点登记簿（原子替换落盘） |
| `spool.enabled` | `true` | 输出失败时落盘缓冲 |
| `spool.path` | 与 registry 同目录的 `spool` | spool 批次目录 |
| `spool.maxBytes` / `maxBatches` | 64MB / `10000` | spool 容量上限，超限触发背压 |
| `http.enabled` / `host` / `port` | `true` / `127.0.0.1` / `5066` | 本地状态口，只绑回环 |
| `remoteConfig.url` | 空（关闭） | 远端配置 JSON 地址 |
| `remoteConfig.intervalMs` | `30000` | 拉取间隔 |
| `remoteConfig.cachePath` | 空 | last-good 配置缓存路径 |
| `inputs[].id` | `type-N` | 输入标识，同时写入事件 `logger` |
| `inputs[].type` | `log` | `log` / `syslog` / `journald` / `exec` |
| `inputs[].paths` | 必填（log） | glob 列表 |
| `inputs[].protocol` / `host` / `port` | `udp` / `0.0.0.0` / 必填（syslog） | syslog 监听参数（`udp` / `tcp`） |
| `inputs[].command` | journald 默认 `journalctl -f -o json --no-pager` | journald/exec 命令；字符串按 `/bin/sh -c` 执行 |
| `inputs[].intervalMs` | `60000` | exec 执行周期 |
| `inputs[].fields` | `{}` | 每条事件都带的静态字段 |
| `inputs[].multiline` | 无 | `pattern`、`negate`、`maxLines`、`timeoutMs` |
| `inputs[].json` | 关闭 | `enabled`、`messageKey`、`levelKey`、`timestampKey` |
| `inputs[].scanIntervalMs` | `1000` | 扫描新增/轮转文件的间隔 |
| `inputs[].closeInactiveMs` | `300000` | 文件静默多久后关闭句柄（并冲刷残留半行/多行） |
| `inputs[].maxLineBytes` | `1048576` | 无换行长行强制切行的上限 |

事件里固定带 `log.file.path` 与 `log.offset`（文件行末尾字节偏移）字段。

## 构建与运行

```bash
mvn -o test
mvn -o package -DskipTests          # 产出 target/z-beat.jar

# 只校验配置
java -jar target/z-beat.jar -c z-beat.json -t

# 启动
export Z_BEAT_COLLECTOR_TOKEN=...   # 来自环境变量 / Secret，不进仓
java -jar target/z-beat.jar -c z-beat.json

# 热重载（改完 inputs 后）
curl -X POST http://127.0.0.1:5066/reload
```

`deploy/z-beat.service` 是 systemd 单元样例（从 `/etc/z-beat/z-beat.env` 注入
`Z_BEAT_COLLECTOR_TOKEN`；启用输出 TLS/mTLS 时同样从该文件注入证书库口令环境变量）。

### 输出 TLS / mTLS

```json
{
  "type": "observer",
  "host": "observer.example.com",
  "port": 14300,
  "tls": {
    "enabled": true,
    "truststore": "/etc/z-beat/tls/ca.p12",
    "keystore": "/etc/z-beat/tls/client.p12"
  }
}
```

- observer 输出走 `SSLSocket`，建连阶段主动握手并校验服务端主机名（HTTPS 规则）；
- HTTP 输出（`https://`）通过 JDK `HttpClient` 使用自定义 `SSLContext`；
- 口令只从 `truststorePasswordEnv` / `keystorePasswordEnv` 指向的环境变量或同名
  JVM 系统属性读取，配置文件里只写变量名。

## 语义边界

- 位点只在批次成功写入所有输出之后推进；observer 协议没有应用层 ACK，发送失败以
  socket 异常/断连为准，HTTP 以非 2xx 为准。崩溃时未确认的批次会在重启后从上次确认位点
  重读或从 spool 回放（至少一次）。
- 半行（未以换行结尾）不立即发出：等补齐换行、文件静默超时/停机冲刷或轮转/截断时处理。
- 运行期不会静默丢事件；只有确定性超帧上限的单条事件会被丢弃并计入 `droppedEvents`。
- 热重载只改输入集；输出/身份/存储等运行期配置变更需重启进程。
- 输出侧支持 TLS/mTLS（observer 帧协议与 HTTP 输出）；输入侧（syslog TCP）暂未内置 TLS；
  journald 之外的系统日志原生库未内置。

## 自研边界（下一步可做）

- 输入侧 TLS（syslog over TLS）与认证授权/多租户配额；
- 更多输入类型（Windows Event Log、K8s 容器日志元数据、syslog 更多方言）；
- 更多输出（Kafka、z-mq、z-search 批量写入）与指标/链路采集。

## 文档目录

本项目文档统一收口在 `_doc/` 下（lead 002 规范八类固定编号表，桶按需存在）:

- [`_doc/001_arch/`](_doc/001_arch/) — 架构、接口、DB schema、协议、路线图
  - [`00-overview.md`](_doc/001_arch/00-overview.md) — 总体设计（架构切分、依赖方向与已知边界）
