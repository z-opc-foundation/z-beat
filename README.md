# z-beat 日志采集代理

服务器侧的 Beats 等价物：常驻进程，按 glob 持续吃本机日志文件，按批次通过
**z-observer 私有帧协议**发送到远端的 `z-observer-admin` 收端。

## 基本信息

| 项 | 值 |
|---|---|
| 父项目 | `io.github.yuku123:z-boot-parent:1.2.6` |
| 本仓坐标 | `io.github.yuku123:z-beat:1.0.0` |
| 产物 | 可执行 fat jar `target/z-beat.jar`（`java -jar target/z-beat.jar -c z-beat.json`） |
| 依赖 | `z-observer-core`（帧协议/鉴权/日志模型）、`z-util-parser-json`；无 Spring、无 Netty |

## 它解决什么

- **采集**：按 glob 持续 tail 日志文件（支持 `*`、`?`、`**` 递归、多路径、多输入），
  只发完整行，重启从确认位点续读。
- **解析**：可选多行合并（按起始行正则切分，支持 `negate` / `maxLines` / `timeoutMs`）；
  可选 JSON 日志抽取 `message` / `level` / `timestamp`，其余顶层键进 `fields`。
- **可靠发送**：有界队列 + 单发送线程；批次发送成功后才推进并落盘位点
  ⇒ 至少一次语义（崩溃重启宁可重发不漏发）；发送失败指数退避重试，
  队列满时采集侧阻塞形成背压，不静默丢数据。
- **轮转/截断**：文件被替换（`fileKey` 变化）先冲旧文件尾巴再从新文件头读；
  文件被截断（size < 已读位点）归零重读。
- **协议一致**：直接复用 `z-observer-core` 的 `FrameCodec` / `CollectorAuth` / `LogBatch`，
  与收端同一份实现：连接第一帧发 `AUTH`（nonce + HMAC-SHA256），密钥只从环境变量或文件读，
  配置里不放明文密钥。
- **可观测**：周期 `HEARTBEAT`；本地 HTTP 状态口（默认 `127.0.0.1:5066`）
  提供 `GET /`、`GET /stats`、`GET /health`。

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
| `output.host` / `output.port` | 必填 / `14300` | 收端采集口 |
| `output.authTokenEnv` | `Z_BEAT_COLLECTOR_TOKEN` | 共享密钥所在环境变量（也兼容同名 JVM 系统属性）；空串=不用环境变量 |
| `output.authTokenFile` | 空 | 密钥文件（去首尾空白）；与 env 二选一，env 优先 |
| `output.batchSize` | `512` | 单批最多事件数 |
| `output.flushIntervalMs` | `1000` | 无新数据时最长攒批等待 |
| `output.maxBatchBytes` | `1048576` | 单批估算字节预算（硬上限受帧体 4MB 约束） |
| `output.retryBackoffMs` / `maxRetryBackoffMs` | `500` / `30000` | 失败重试退避 |
| `output.heartbeatIntervalMs` | `10000` | 心跳间隔 |
| `registry.path` | `data/registry.json` | 文件位点登记簿（原子替换落盘） |
| `http.enabled` / `host` / `port` | `true` / `127.0.0.1` / `5066` | 本地状态口，只绑回环 |
| `inputs[].id` | `log-N` | 输入标识，同时写入事件 `logger` |
| `inputs[].paths` | 必填非空 | glob 列表 |
| `inputs[].fields` | `{}` | 每条事件都带的静态字段 |
| `inputs[].multiline` | 无 | `pattern`、`negate`、`maxLines`、`timeoutMs` |
| `inputs[].json` | 关闭 | `enabled`、`messageKey`、`levelKey`、`timestampKey` |
| `inputs[].scanIntervalMs` | `1000` | 扫描新增/轮转文件的间隔 |
| `inputs[].closeInactiveMs` | `300000` | 文件静默多久后关闭句柄（并冲刷残留半行/多行） |
| `inputs[].maxLineBytes` | `1048576` | 无换行长行强制切行的上限 |

事件里固定带 `log.file.path` 与 `log.offset`（该行末尾字节偏移）两个字段。

## 构建与运行

```bash
mvn -o test
mvn -o package -DskipTests          # 产出 target/z-beat.jar

# 只校验配置
java -jar target/z-beat.jar -c z-beat.json -t

# 启动
export Z_BEAT_COLLECTOR_TOKEN=...   # 来自环境变量 / Secret，不进仓
java -jar target/z-beat.jar -c z-beat.json
```

`deploy/z-beat.service` 是 systemd 单元样例（从 `/etc/z-beat/z-beat.env` 注入
`Z_BEAT_COLLECTOR_TOKEN`）。

## 位点与语义边界

- 位点只在批次成功写入收端 socket 之后推进；协议没有应用层 ACK，发送失败以
  socket 异常/断连为准。崩溃时未确认的批次会在重启后从上次确认位点重读（至少一次）。
- 半行（未以换行结尾）不立即发出：等补齐换行、文件静默超时/停机冲刷或轮转/截断时处理。
- 收端不可用时会持续退避重试，采集侧因队列满而阻塞（背压）；停机时仅给
  5 秒宽限期冲刷队列，超时放弃的批次不推进位点，下次启动重读。**运行期不会静默丢事件**，
  只有确定性超帧上限的单条事件才会被丢弃并计入 `droppedEvents`。

## 自研边界（下一步可做）

- 目前只有 `log` 文件输入；`journald`、syslog TCP/UDP、Windows Event Log、容器日志路径
  可在此基础上扩输入类型。
- 目前只输出到 z-observer 采集口（`LOG_BATCH` + `HEARTBEAT`）；指标/链路/其他
  输出（Kafka、HTTP、z-mq）是后续扩展点。
