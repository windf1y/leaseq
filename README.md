# LeaseQ

[![Go](https://img.shields.io/badge/go-1.22%2B-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![CI](https://github.com/windf1y/leaseq/actions/workflows/ci.yml/badge.svg)](https://github.com/windf1y/leaseq/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

一个单二进制、零依赖的**任务租赁队列**。生产方投递任务，消费方通过 HTTP 领取，
租约到期自动回收，失败按退避重试，耗尽后进死信。

面向"多进程抢同一批活"的场景：谁领到活谁就要对结果负责，掉线由租约兜底，
重复投递由幂等键合并，同一资源的并发访问由互斥键挡住。

![控制台](docs/dashboard.png)

## 快速开始

```bash
go run ./cmd/leaseqd                  # 默认监听 127.0.0.1:18500
```

浏览器打开 <http://127.0.0.1:18500> 就是控制台；下面是同一套 HTTP 接口：

```bash
# 建队列：最多 4 个并发，最多 2000 个等待，租约 60s
curl -X PUT localhost:18500/api/v1/queues/discover.page \
  -d '{"max_running":4,"capacity":2000,"lease_ms":60000}'

# 投递一条任务，payload 是任意 JSON
curl -X POST localhost:18500/api/v1/jobs \
  -d '{"queue_name":"discover.page","dedupe_key":"page:42",
       "mutex_keys":["site:example.com"],"payload":{"url":"https://example.com/42"}}'

# 领取（204 表示暂时没活）
curl -X POST localhost:18500/api/v1/queues/discover.page/claim

# 交账
curl -X POST localhost:18500/api/v1/jobs/1/complete -d '{"lease_token":"<上一步返回的 token>"}'
```

编译成二进制部署：

```bash
go build -o leaseqd ./cmd/leaseqd
./leaseqd -addr 0.0.0.0:18500 -retain 30m
```

## 核心语义

| 概念 | 行为 |
|---|---|
| **租约（fencing）** | `claim` 签发唯一 `lease_token` 和有效期。`complete`/`fail`/`defer`/`transfer` 都必须带令牌，令牌不符或已过期一律拒绝——掉线进程的缓慢回调改不了别人的任务。 |
| **幂等键** | 同一队列内，`dedupe_key` 相同的未结束任务只保留一条。重复投递直接返回已存在的那条，用于"同一页面被多个触发源重复发现"。任务结束后可再次入队。 |
| **互斥键** | `mutex_keys` 是**全局**的（跨队列）：持有者未释放前，任何队列都领不到同键任务。用于"同一站点同一时刻只跑一个抓取"，与幂等键的区别是不合并、只排队。 |
| **优先级 + 保底槽位** | `priority` 越大越先领；负优先级不能用 `reserve_slots` 保留的槽位，保证低频的常规任务不会被高频的补采任务饿死。 |
| **状态机** | `queued → running → succeeded / dead`，失败或延期进入 `retry_wait`，换道进入 `waiting_transfer`。每次流转都经过同一个状态机，索引与计数不会漂移。 |
| **容量背压** | `capacity` 只统计等待中的任务（`queued`/`retry_wait`/`waiting_transfer`），运行中的不占。满了返回 `409 queue_full`，投递方自己决定降级。 |

## HTTP API

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/` | 控制台（队列总览、任务列表、暂停/清空/配置/领取） |
| `GET` | `/api/v1/queues` | 所有队列的配置与计数 |
| `PUT` | `/api/v1/queues/{name}` | 新建或热更新队列 |
| `POST` | `/api/v1/queues/{name}/claim` | 领取一条任务，`204` 表示暂无 |
| `POST` | `/api/v1/queues/{name}/pause` \| `/resume` | 暂停只停派发，不拒收 |
| `POST` | `/api/v1/queues/{name}/purge` | 清空等待中的任务 |
| `DELETE` | `/api/v1/queues/{name}?force=true` | 删除队列；有运行中任务时需 `force` |
| `GET` | `/api/v1/jobs?queue=&status=&limit=&offset=` | 任务分页，默认 100，上限 1000 |
| `POST` | `/api/v1/jobs` | 投递任务 |
| `POST` | `/api/v1/jobs/{id}/heartbeat` | 续租 |
| `POST` | `/api/v1/jobs/{id}/complete` | 成功交账 |
| `POST` | `/api/v1/jobs/{id}/fail` | 失败，带 `backoff_ms` 与 `error` |
| `POST` | `/api/v1/jobs/{id}/defer` | 延期，不消耗尝试次数 |
| `POST` | `/api/v1/jobs/{id}/transfer` | 换到另一条队列，保留互斥键 |
| `POST` | `/api/v1/jobs/{id}/retry` | 死信重放（人工介入，不需要令牌） |

错误统一为 `{"code":"...","error":"..."}`，`code` 供程序判断：`not_found`、`queue_full`、
`queue_busy`、`lease_invalid`、`dedupe_conflict`、`invalid_request`。请求体上限 2 MiB。

## 架构

```
cmd/leaseqd              守护进程：HTTP 服务 + 后台维护（回收过期租约、清理已结束任务）
internal/api             HTTP 路由、JSON 编解码、内嵌控制台 ui.html
internal/store           领域模型（Job/QueueConfig/错误）+ Store 接口
internal/store/memstore  进程内实现：任务表 + 等待/运行索引 + 互斥键索引 + 幂等索引
test/                    对外语义验收与并发压测（独立模块，只走 HTTP）
```

存储层是可替换的：`store.Store` 用 15 个方法描述了全部语义（租约守卫、状态流转、
维护任务），换成 SQLite/PostgreSQL 时上层的 API 与控制台不需要改动，契约里写明了
必须保持的四条不变量。

## 日志

标准库 `log/slog`，输出到 stderr，默认 `text` 格式：

```bash
./leaseqd -log-level debug      # 每个 HTTP 请求一行（默认关闭，原因见下）
./leaseqd -log-format json      # 接采集器或 jq
```

| 级别 | 内容 |
|---|---|
| `debug` | 每个 HTTP 请求：method、path、status、耗时、request_id（含 404） |
| `info` | 启动、优雅关闭、维护结果、队列暂停/恢复 |
| `warn` | 4xx（`queue_full`、`lease_invalid` 等）、清空队列、删除队列、死信重放、维护失败 |
| `error` | 5xx、端口占用 |

访问日志放在 `debug` 是有意的：5 万条任务会产生十几万次请求，默认逐条记账的 IO
本身就能把吞吐拉下来。要查链路再开，查完关掉。

响应头始终带 `X-Request-Id`（调用方传了就沿用），出问题时可以和客户端日志对上。
任务级的"谁领的、第几次失败"目前没有独立事件流水，只能从 `last_error` 和访问日志里的
`POST /api/v1/jobs/{id}/fail` 反推。

## 测试

```bash
bash test/run_tests.sh      # 全量约 35 秒
```

四层，从内到外：

1. `go vet` + `go test ./...`：状态机、索引一致性、并发安全、规模回归（33 个用例）
2. `test/rules.py`：17 条对外业务规则、80 项断言（租约过期、退避、死信、换道、互斥…）
3. `test/load.py`：5000 条任务 + 四类故障注入，逐条对账
4. `test/pq`：Go 写的生产者-消费者压测，默认 5 万条，跑完核对不丢不重

```bash
bash test/run_tests.sh --race                      # 单测加竞态检测
bash test/run_tests.sh --skip-unit --skip-load --pq-jobs 200000 --pq-queues 32
```

细节见 [test/README.md](test/README.md)。

## 性能

单进程、单机（144 核，客户端与队列同机），payload ≈256 B：

| 任务数 | 队列 | 消费者 | 耗时 | 吞吐 | p50 / p95 / p99 |
|---|---|---|---|---|---|
| 20,000 | 16 | 8 | 5.8s | 3,437 条/秒 | 1 / 3 / 4 ms |
| 20,000 | 16 | 16 | 4.4s | 4,512 条/秒 | 1 / 4 / 5 ms |
| 50,000 | 16 | 16 | 10.1s | 4,936 条/秒 | 1 / 4 / 5 ms |
| 100,000 | 16 | 16 | 16.7s | 5,982 条/秒 | 1 / 4 / 5 ms |
| 200,000 | 32 | 16 | 32.1s | 6,226 条/秒 | 1 / 4 / 6 ms |

延迟是"领取 → 交账"的队列与 HTTP 开销，不含业务处理时间。

## 已知边界

- **数据在内存**：重启即清空。定位是调度面，不是持久化账本；需要落盘时换 `Store` 实现。
- **单进程一把锁**：消费者从 16 加到 32/64，吞吐反而下降（锁竞争 + 领取时扫描等待集）。
  约 6k 条/秒是当前实现的拐点。再往上：把任务摊到更多队列（等待集变小），或换分片存储。
- **无鉴权**：假设部署在内网或反向代理之后。
- **时间基准**：租约用服务端时钟判断，多机部署时要保证 NTP 正常。

## License

[MIT](LICENSE)
