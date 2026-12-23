# 直播弹幕服务

在项目根目录执行命令。服务端、消费者、交互客户端分别使用 `./cmd/server`、`./cmd/consumer`、`./cmd/client`。WebSocket 压测使用 `./cmd/benchmark`，Kafka 压测使用 `./cmd/benchmark/kafka`。下文保留原来的实验记录和演示步骤。

## 日志与吞吐

默认输出 JSON。追踪一条弹幕时临时用 `APP_ENV=dev go run ./cmd/server` 和 `APP_ENV=dev go run ./cmd/consumer`，压测时不要开启 Debug。

| 级别 | 范围 |
| --- | --- |
| Debug | 单条弹幕、点赞、入房退房、单条入库。按 `room_id` 和 `event_id` 关联 |
| Info | 启停、分区分配、每次逻辑批次写库成功与进度标记、消费者周期吞吐 |
| Warn | 客户端无效输入、握手被拒、异常弹幕、临时写库重试 |
| Error | 发布或入队失败、Kafka 异步错误、连接读写故障、分区暂停、依赖重连、批量写库失败。不打印 SQL 和正文 |

Kafka 消费者默认每 3 秒统计一次吞吐量，无活动的窗口省略。停止时汇总最后一个有变化的窗口。速率使用计数器增量除以实际秒数，末窗较短时不宜据此判断峰值。

- `consumer.throughput` 按进程跨分区统计，`decoded_qps` 是有效消息解码速率，`saved_qps` 是每秒实际新增行数。`rows`、`duplicates`、`batches`、`failed_batches` 分别是窗口内新增行数、重复事件数、成功批数和失败批数。
- 每次成功写库后输出 `kafka.offset_marked`，其中 `rows` 是本批收到的记录数，等于 `inserted` 加 `duplicates`。整批都是重复事件时仍会标记进度，实际提交由 Sarama 完成。消费者连接关闭 `clientFoundRows`，确保重放不计入新增行数。
- `quarantined` 统计窗口内确认隔离的消息次数，包含已隔离消息重放。`db_retries` 统计正常写入和隔离写入的重试次数。

## Kafka 消费者故障恢复

消费者启动时自动创建 MySQL 隔离表 `danmaku_quarantine`。仍然使用原来的消费者组、主题和 `MYSQL_DSN`，首次升级需要建表权限。数据库暂时无法连接或 Kafka 会话异常返回时，消费者按 1、2、4、8、16、30 秒退避重连，之后每次等待 30 秒。启动时识别到的配置、权限和表结构错误会终止启动，请根据日志修复。

| 情况 | 处理方式 |
| --- | --- |
| 非法 UTF-8、JSON 或字段类型错误、缺少必要字段、无效时间、编号不合法、房间号超出 TEXT 容量 | 先写入同分区前面的正常弹幕，再持久化原始消息和错误码。确认隔离成功后才标记该条位点，继续消费后面的消息 |
| 写库超时、断连、死锁或锁等待超时 | 保留当前批次，分别等待 0.5、1、2 秒后重试，记录 `mysql.retry` |
| 快速重试耗尽或其他未知写库错误 | 停止读取该分区后续消息，每 30 秒重试原写入，记录 `mysql.partition_paused`。成功后记录 `mysql.recovered` 并继续。其他分区独立运行 |
| 停机或重平衡 | 中断等待。尚未发起写入的尾批最多尝试一次，写入期限 5 秒。未确认的消息依靠 Kafka 重放 |

隔离表以 `topic`、`partition_id`、`kafka_offset` 为联合主键。同一位点重放时要核对原始键和原文，内容不一致时保留原记录并暂停该分区。隔离表与正常弹幕使用同一个数据库，数据库不可用时两者都不会跳过失败的位点。

排查 `kafka.quarantined` 时可以先查元数据。隔离表的 `record_key` 和 `payload` 保存原始字节，可能含有用户内容，需限制读取权限。系统不会自动重投或清除隔离记录。

```sql
SELECT topic, partition_id, kafka_offset, reason, created_at, OCTET_LENGTH(payload) AS payload_bytes
FROM danmaku_quarantine
ORDER BY created_at DESC
LIMIT 20;
```

## 弹幕入库去重与旧表升级

消费者启动时使用 GORM 为 `danmaku_records` 创建或补齐 `event_id` 列和唯一索引 `ux_danmaku_event_id`。项目使用 MySQL 8.4，编号最长 128 个字符，按 `utf8mb4_0900_bin` 区分大小写。首次升级前请备份数据库，先启动一个新版本消费者完成迁移再启动其他实例。建索引需要相应的 DDL 权限，大表建议在低峰期升级。

- 新弹幕使用服务端生成的编号。旧 Kafka 记录缺少编号时使用 `kafka:<topic>:<partition>:<offset>`。同一编号只保留首次入库的内容，正文相同但编号不同的弹幕各自保留。
- 旧表中无法还原编号的历史行保留原值，新增列为 `NULL`。重放迁移前已入库的消息时，无法与这些历史行自动匹配。请沿用原消费者组和已提交位点。
- 同批、跨批或并发重放由 MySQL 唯一索引去重。整批成功才标记最后一条消息，写库失败不推进位点。重复请求如果生成了新的事件编号，仍会作为新的弹幕入库。
- 如启动时出现 `mysql.index_check_failed`，请用 `SHOW CREATE TABLE danmaku_records` 检查列和索引。除自增主键外，表上应只有完整的 `event_id` 唯一键，避免其他唯一键冲突时被误判为重放。

运行 `go test -race ./...` 可检查常规逻辑。MySQL 集成测试默认跳过，显式指定隔离测试实例后运行 `DANMAKU_TEST_MYSQL_DSN='root:密码@tcp(127.0.0.1:3307)/' go test -count=1 -run '^TestMySQL' ./internal/consumer`。测试会创建并清理独立的随机库，需要测试账号有建库和删库权限。

## 当前 WebSocket 广播机制

[Manager](internal/ws/manager.go) 把房间按编号分到 100 个分片，每片一个 Worker。同一房间的广播按任务入队顺序处理。提交时在分片读锁内复制成员列表，Worker 在锁外向连接的发送队列投递。快照只包含提交时的成员，已经关闭队列的连接会被跳过。任务和成员切片由 `sync.Pool` 复用，所有接收者共享同一个只读的 `*Frame`。

- Redis 订阅调用 `Broadcast(roomID, message, false)`，提交后即可继续接收，返回值只包含提交阶段跳过的连接数。业务层推送在线人数和点赞数时调用 `Broadcast(roomID, message, true)`，等待 Worker 完成投递并返回本次未能入队的连接数。两种模式都不等待网络写入。
- 所有分片共用 1,000 个待处理任务名额。名额耗尽时跳过本次整房广播。
- 每条连接的发送队列容量为 256。队列满时只跳过该连接，不阻塞其他连接。
- `NewManager` 会启动 Worker，使用完调用 `Close`。它等待已接收的任务处理完毕，再关闭剩余连接的发送队列。可用 `go test -race ./internal/ws` 检查广播、退房和关闭的并发行为。

下面的第 19–20 天数据来自引入 Worker 前的实现。

## 第 19–20 天 · WebSocket 并发压测与发送队列实验

在项目根目录执行。先在测试环境启动 Redis、Kafka 和原项目服务。若服务已运行，直接用第二组命令。

```bash
docker compose up -d redis kafka
# 等待 Redis 和 Kafka 就绪
go run ./cmd/server
```

另开终端，每条命令单独运行。第一条只测连接，后三条分别对应约 5,000、50,000 和 250,000 次下行投递/秒。

```bash
go run ./cmd/benchmark -clients 100 -qps 0 -duration 10s
go run ./cmd/benchmark -clients 100 -senders 5 -qps 50 -duration 5s -drain 1s
go run ./cmd/benchmark -clients 250 -senders 10 -qps 200 -duration 5s -drain 1s
go run ./cmd/benchmark -clients 500 -senders 20 -qps 500 -duration 5s -drain 1s
```

默认目标为 `ws://127.0.0.1:8080/ws`，可通过 `-url` 更换。每次自动创建独立房间，也可指定 `-room`。服务端会按正常流程把测试弹幕发布到 Redis 并写入 Kafka，运行中的消费者会继续写入 MySQL。请使用测试环境，独立房间只隔离广播。

### 压测过程

1. 用 `-parallel` 限制同时建连数（默认 32）。每条连接携带同一 `room_id` 和独立的正整数 `user_id`。服务端先升级连接再入房，工具通过 Ping/Pong 确认读循环已经启动。单次建连和写入超时默认 5 秒，可用 `-timeout` 调整。
2. 所有建连尝试结束后，从就绪连接中选取 `-senders` 个发送者，所有连接都接收广播，包括发送者自己。`-qps` 是所有发送者合计的目标速率。各发送者错开发送，落后时跳过过期时隙。中途断开不重连。
3. 发送 `{"type":101,"data":{"content":"本轮标记:序号"}}`。每个接收者按序号独立去重，允许乱序。重复广播记入 `duplicates`，`102` 统计包、其他轮次和无关帧记入 `ignored`。
4. 每隔 `-interval`（默认 1 秒）采样。持续 `-duration` 后停发，再读 `-drain`（默认 2 秒），最后汇总并关闭连接。用 `go run ./cmd/benchmark -h` 查看完整参数。

### 看懂日志

默认沿用项目的 JSON 日志。按 `room_id` 区分不同轮次。

| 观察项 | 字段 | 口径 |
| --- | --- | --- |
| 连接数 | `target_clients`、`connected`、`active` | 目标数量、开始发送时就绪数、采样时仍在线数。另看 `dial_failed`、`read_errors`、`write_errors` |
| 上行 QPS | `up_qps` | 成功写入 WebSocket 的弹幕数 / 实际秒数。服务端没有逐条 ACK，写入成功不能证明 Redis 或 Kafka 投递成功 |
| 下行 QPS | `down_qps` | 所有连接收到的本轮有效、去重弹幕总数 / 实际秒数 |
| 客户端待收量 | `backlog` | `max(sent × connected − received, 0)`。包含在途、排队和可能丢失的投递。`peak_backlog` 取各采样点和停发时刻的最大值 |
| 接收缺口 | `gap`、`gap_ratio` | 排空后仍未收到的投递数及其占应收量的比例。应收量 `expected = sent × connected`，中途断开仍计入，建连失败不计入 |

`wsbench.sample` 的 QPS 用相邻采样差值计算。`wsbench.finished` 的 QPS 只覆盖发送阶段，累计 `received` 包括排空阶段。比较 `backlog_at_stop` 和 `gap` 可以看出停发后追上了多少条。延长排空窗口后缺口可能缩小，不能据此直接认定永久丢包。

服务端不再采样发送队列深度或汇总投递次数。压测客户端的 `backlog` 包含在途消息，无法单凭它判断服务端队列是否已满。

### 第 19 天 · 本地短测记录（队列容量 16）

WSL Ubuntu、Go 1.27.3，压测工具和单实例 `cmd/server` 在同一台机器上。使用隔离的 Redis 7 和 Kafka 4.0.0，未启动 MySQL 消费者。每组发送 5 秒，每秒采样一次，停发后再读 1 秒。

| 就绪连接 | 发送者 | 实测上行 QPS | 实测下行 QPS | 采样待收峰值 | 停发时待收 | 最终实收 / 应收 | 缺口 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 5 | 50.00 | 4,999.57 | 0 | 0 | 25,000 / 25,000 | 0 |
| 250 | 10 | 199.95 | 49,988.45 | 0 | 0 | 250,000 / 250,000 | 0 |
| 500 | 20 | 500.00 | 249,914.09 | 537 | 426 | 1,250,000 / 1,250,000 | 0 |

500 连接这轮写入 2,500 条弹幕，停发时还有 426 次投递未收到，随后 1 秒内全部补齐。服务端周期采样的队列总深度和累计队满丢弃均为 0。采样可能错过短暂积压，这些结果仅反映本机短测，不能推断长期容量上限。

### 第 20 天 · 从 16 扩到 256

**问题**　单个连接的写协程短时跟不上广播时，能否靠增加队列容量减少漏收？本轮只调整 [服务端每条连接的发送队列](internal/ws/client.go)，保留[队满时跳过本次投递的逻辑](internal/ws/manager.go)，未引入广播 Worker 或 `sync.Pool`。

两轮都在单个房间使用 1,000 个连接、20 个发送者。重启对应版本的服务端后执行同一条命令。

```bash
go run ./cmd/benchmark -clients 1000 -senders 20 -qps 500 -duration 30s -drain 2s
```

| 指标 | 容量 16 | 容量 256 |
| --- | ---: | ---: |
| 开始 / 结束时的连接数 | 1,000 / 997 | 1,000 / 1,000 |
| 成功发送弹幕数 | 14,629 | 14,080 |
| 实际上行 QPS | 487.58 | 469.33 |
| 实际下行 QPS | 486,900.52 | 469,027.16 |
| 采样待收峰值 | 26,631 | 29,888 |
| 停发时待收 | 20,261 | 8,995 |
| 排空后实收 / 应收 | 14,611,886 / 14,629,000 | 14,080,000 / 14,080,000 |
| 最终缺口 | 17,114（0.117%） | 0（0%） |
| 压测端读 / 写错误 | 3 / 3 | 0 / 0 |

**观察**　容量 16 时，当时服务端记录的队满跳过次数为 17,105 次，解释了绝大部分缺口。容量 256 时，停发后 2 秒内补齐了剩余的 8,995 次投递。这一轮只有客户端记录，未直接测得服务端队满次数。

**结论**　暂时保留 256。本轮收齐了所有应收弹幕，未观察到吞吐提升。两次目标速率相同，但[压测器](cmd/benchmark/main.go)跟不上时会跳过发送时隙，第二轮实际少发 549 条（约 3.75%）。单次对照无法把差异全部归因于扩容，也无法确认 256 是最优值。两轮均未同步记录内存和端到端延迟。

**复核方法**　保持机器、日志方式、消费者状态和消息大小一致，交替运行两种容量各 3 次。按相近的实测上行 QPS 比较客户端的 `gap_ratio`、`peak_backlog` 以及服务端的 CPU 和常驻内存。

## 第 21 天 · 10 分钟演示直播弹幕系统

**演示目标**　用一条带标记的弹幕说明实时广播和异步入库如何配合。暂停消费者时，另一台服务上的观众仍能看到弹幕。恢复消费后，在 MySQL 查到同一条弹幕。

```mermaid
flowchart LR
    A[客户端 A] -->|101 弹幕| S1[服务 A · 8080]
    S1 --> R[Redis Pub/Sub]
    R --> S1
    R --> S2[服务 B · 8081]
    S1 -->|房间广播| A
    S2 -->|房间广播| B[客户端 B]
    S1 --> K[Kafka]
    K --> C[消费者]
    C --> M[(MySQL)]
```

### 0–3 分钟 · 启动

在项目根目录操作。使用本地测试环境，两个服务实例共享 Redis 和 Kafka。默认消费者组会继续处理历史积压，演示前先确认 `MYSQL_DSN` 指向测试库，或让它使用 Compose 默认值。不要清空已有数据。

```bash
docker compose up -d redis kafka mysql
docker compose ps
```

依赖就绪后，每条命令在单独的终端运行。若同端口已运行当前版本，可直接复用。

| 终端 | 命令 |
| --- | --- |
| 服务 A | `go run ./cmd/server -port 8080` |
| 服务 B | `go run ./cmd/server -port 8081` |
| 客户端 A | `go run ./cmd/client -port 8080 -room day21 -user 101` |
| 客户端 B | `go run ./cmd/client -port 8081 -room day21 -user 102` |
| 消费者 | `go run ./cmd/consumer -group KafkaConsumerGroupID` |

如果客户端无法连接，先执行 `curl -fsS http://127.0.0.1:8080/healthz`，再检查 8081。两个接口都应返回 `ok`。若初次启动时 Kafka 主题还未创建，先发一条测试弹幕，检查服务端有无 `kafka.delivery_failed`，再启动消费者。

### 3–5 分钟 · 跨实例广播和点赞

1. 在客户端 A 输入 `day21-live` 并回车。A、B 都应收到 `type=101`，核对两端的 `data.event_id` 相同。
2. 等待一到两个统计周期。若只有这两个客户端，双方的 `type=102` 应显示 `online=2`。记下当前 `likes`。
3. 在 A 单独输入 `1`，客户端会发送一次 `103` 点赞。确认双方接下来的统计包中 `likes` 比刚才增加 1。服务端每 3 秒汇总一次。

### 5–8 分钟 · 暂停消费与恢复

1. 先确认消费者输出 `kafka.offset_marked`，并等下面命令显示 `danmaku_save_topic` 的各分区 `LAG` 为 0。这里只运行本次演示的一个消费者，避免同组其他进程接管。
2. 在消费者终端按 `Ctrl+C`，保留两个服务、两个客户端和中间件。在 A 依次发送 `day21-replay-01`、`day21-replay-02`、`day21-replay-03`。重复演示时换一组新标记。
3. 确认 B 收到三条弹幕。再次检查消费进度，记录 `LAG` 增长。此时消费者组可能提示没有在线成员，已提交的位点仍可用于对照。
4. 用原命令、原组名重启消费者。等待 `kafka.offset_marked`，再次检查 `LAG` 是否回到 0。写库后还需要等待 Kafka 提交位点。

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group KafkaConsumerGroupID
```

这里的 `LAG` 衡量消费者组尚未提交的 Kafka 消息。第 20 天压测的 `backlog` 衡量客户端尚未收到的广播投递，二者按不同单位计数。

### 8–10 分钟 · 数据库核验和排障

使用 Compose 中配置的本地 MySQL 密码登录。可以在停消费者后、恢复消费后各执行一次查询，对比结果。

```bash
docker compose exec mysql mysql -uroot -p danmaku_db
```

```sql
SELECT id, event_id, room_id, user_id, content, send_time
FROM danmaku_records
WHERE room_id = 'day21' AND user_id = 101
  AND content IN ('day21-replay-01', 'day21-replay-02', 'day21-replay-03')
ORDER BY id;
```

**验收**　确认三条新标记都已入库，核对 `event_id` 与客户端收到的 `data.event_id` 一致。每个新编号应只对应一行。

**排障案例**　如果 B 收到了弹幕但查不到记录，先查服务端的 `kafka.enqueue_failed`、`kafka.delivery_failed`，再查消费者的 `kafka.offset_marked` 或 `mysql.save_failed`。需要按 `event_id` 追踪单条弹幕时，在 Debug 下复现，查找 `kafka.enqueued`、`kafka.received` 和 `mysql.saved`。本次暂停消费演示中，应观察到广播正常、消费进度停滞，恢复后消费进度追上且数据库出现记录。

演示结束后，两个客户端输入 `/quit`，用 `Ctrl+C` 停止本次启动的 Go 进程。
