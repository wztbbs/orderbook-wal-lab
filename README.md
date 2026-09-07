# orderbook-wal-lab

一个 Go 实现的单节点、多市场限价订单簿撮合引擎，具备基于 RocksDB 的预写日志（WAL）提供持久化与崩溃恢复能力、落 SQLite 的订单簿事件日志（事实源），以及由事件流驱动的复式记账账户与清结算。

这是一个实验性（lab）项目：撮合引擎功能完整，而 WAL 层的部分能力仍在建设中（见 [WAL 当前状态](#wal-当前状态)）。

核心特性：

- **Disruptor 风格环形缓冲区**（按市场一个）——无锁 MPSC 生产者，每个订单簿单消费者协程。
- **先落 WAL 再撮合**——每条命令先经 group commit 持久化，然后才参与撮合。
- **热路径零分配**——订单/命令/日志使用 `sync.Pool`，价格档位使用基于 arena 的池化跳表。
- **快照 + WAL 重放**——带 CRC32 校验的时间点快照，两代轮转（`snapshot.0/` / `snapshot.1/`，取最新有效代、自动回退），随后从快照记录的序列号继续重放 WAL。
- 丰富的订单类型：限价、市价、IOC、FOK、Post-Only，以及冰山单。
- **订单簿事件日志**——撮合事件流落进 SQLite `order_book_events` 表（带幂等键与哈希链）；它是事实源，任何"当前状态"都是可从事件重建的下游投影。
- **复式记账账户与清结算**——独立 `accounts` 包：TCC 三态（网关预冻结 → 成交事件结算 → 撤单/拒单解冻）、价格改善即时退回、seq 缺口与哈希链 fail-stop、三层对账。

## 构建与测试

```bash
# grocksdb 需要 RocksDB C++ 库（macOS 上可用 `brew install rocksdb`）
go build ./...
go test ./matching/... ./persistence/...

# 基准测试（撮合、WAL、LLRB 与跳表对比；在 `bench` build tag 之下）
go test -tags bench -bench=. -benchmem ./matching/...
```

## 项目结构

```text
orderbook-wal-lab/
├── main.go                      # 演示入口：引擎 + WAL 接线、创建市场、优雅关闭
├── go.mod / go.sum
├── common/
│   ├── models.go                # Order 结构体（侵入式链表指针、冰山字段）、InputEvent、
│   │                            #   DepthChange、版本常量、HA 状态脚手架（未使用）
│   ├── error.go                 # 哨兵错误：ErrWALShutdown、ErrWALTimeout、ErrShutdown 等
│   └── logger.go                # 全局 slog JSON 日志器
├── matching/
│   ├── engine.go                # MatchingEngine：市场注册表（sync.Map）、命令路由、
│   │                            #   PlaceOrder/AmendOrder/CancelOrder API、快照/恢复、Shutdown
│   ├── enginemanager.go         # EngineManager 桩（占位）
│   ├── disruptor.go             # 通用无锁 MPSC RingBuffer[T]：CAS Claim/Commit、
│   │                            #   published[] 槽位可见性、单消费者循环、优雅排空
│   ├── orderbook.go             # OrderBook actor：买/卖两侧队列、状态机、簿内 SeqID、
│   │                            #   WAL 攒批、撮合处理器、冰山补单、快照
│   ├── queue.go                 # 订单簿的一侧：跳表索引的价格档位，
│   │                            #   每个价格一条 FIFO 双向订单链表
│   ├── helper.go                # 从日志投影深度变化
│   ├── snapshot.go              # 快照文件格式：分段、footer 布局、CRC32、代际轮转
│   ├── protocol/
│   │   ├── command.go           # 命令信封（MarketID/SeqID/Type/Payload）、命令类型
│   │   ├── types.go             # Side、OrderType、LogType、RejectReason、深度/统计响应
│   │   └── serializer.go        # Serializer 接口，基于 sonic 的 JSON 实现
│   ├── structure/
│   │   ├── pooled_skiplist.go   # 基于 arena 的池化跳表（订单簿使用的价格索引）
│   │   └── llrb_tree.go         # 基于 arena 的 LLRB 树（基准测试对照，未接入）
│   └── *_test.go                # 订单簿 / 冰山单 / 引擎的测试与基准
├── orderlog/
│   ├── log.go                   # PublishLog 接口、OrderBookLog 事件（open/match/cancel/...）、
│   │                            #   对象池、事件构造函数
│   ├── memory.go                # MemoryPublishLog 落地端（测试用）
│   └── discard.go               # DiscardPublishLog 落地端（基准测试用）
└── persistence/
    ├── wal.go                   # WALEngine（RocksDB）：AppendBatch + group-commit 协程、
    │                            #   WALRecord、重放辅助方法
    └── event_store.go           # EventStore（SQLite）：实现 PublishLog，
                                 #   把撮合事件追加进 order_book_events 事件日志
```

账户与清结算（`accounts/`）：

```text
accounts/
├── store.go                   # 账本 SQLite schema：ledger_entries 复式流水、
│                              #   account_balances 余额投影、consumer_offsets 消费位点、
│                              #   recon_reports 对账结果
├── event.go                   # Event：账户域输入契约（集成事件）+
│                              #   订单簿事件 → 账户事件的翻译函数
├── stream.go                  # Stream：进程内事件流（channel 模拟 MQ，
│                              #   单生产者单消费者，FIFO）
├── relay.go                   # Relay：实现 PublishLog，管道编排——
│                              #   事件先落库（EventStore），再翻译投递进 Stream
├── ledger.go                  # Ledger：账户事件消费者（Confirm/Cancel），
│                              #   seq 缺口 + 哈希链 fail-stop，Freeze（Try），Deposit
├── gateway.go                 # Gateway：下单前的资金闸门，预冻结后转发引擎
├── recon.go                   # 三层对账：journal 平衡 / 投影一致 / 偿付能力
└── ledger_test.go             # 结算、幂等重放、断链停机、对账、引擎端到端测试
```

注：`matching/consumer.go` 和 `matching/skiplist.go` 只是注释桩；实际的消费者逻辑在 `OrderBook.OnBatch` 中，实际的跳表实现在 `matching/structure/pooled_skiplist.go` 中。

依赖方向：

```text
main → matching → orderlog → common/protocol
              ↘ persistence ↗
accounts → orderlog（PublishLog/事件翻译）、common、matching/protocol（类型）
```

## 账户与清结算（accounts/）

`accounts/` 是订单流之外的第二条业务线：**钱的正确性**。撮合的正确性是"状态可重建"，账户的正确性是"每一分钱有来有去"。整体按 TCC 语义组织，但跑在有序事件流上：

```text
Try:     下单网关（Gateway.PlaceOrder）在命令进引擎之前预冻结资金
         买单冻结 quote（price*size），卖单冻结 base（size），市价买按 quote_size 冻结预算
Confirm: 撮合产生的成交事件驱动结算——买方冻结按订单价释放，
         成交价的金额转给卖方，价格改善部分立即退回可用
Cancel:  撤单 / 拒单事件释放订单的剩余冻结（由流水聚合推导，不需要冻结单据表）
```

**事件怎么到达账户**：撮合引擎的事件落地端是 `Relay`（实现 `PublishLog`），它把每批事件先交给 `EventStore` 落库（事实源），再翻译成账户域的 `Event`（集成事件，账户侧不依赖撮合内部结构），投进进程内事件流 `Stream`（channel 模拟 MQ，单生产者单消费者 FIFO）；`Ledger.Run` 在独立协程上消费。序号与哈希链（`SeqID`/`PrevHash`/`Hash`）随事件原样继承，账户端的幂等、缺口与断链校验不受影响。

```text
撮合引擎 ──PublishLog──► Relay ──► EventStore（order_book_events，落库）
                          └──► Stream（账户事件流）──► Ledger（结算/解冻）
```

**为什么撮合核心不动**：冻结在引擎之外的网关层做，结算由事件流驱动，replay 走 `ReplayCommand` 只重建订单簿、不产生账户副作用——账户侧靠幂等消费兜住重复事件。这正是"命令进 WAL、事件进流水"的边界。

### 表设计

| 表 | 角色 |
|---|---|
| `ledger_entries` | 复式记账流水（**唯一真相**）：每条分录含 journal_id、user/asset/子账户、带符号金额、biz_type、关联订单号、事件 seq；冻结就是 `available → frozen` 子账户间转账 |
| `account_balances` | 余额投影（查询用，可从流水重算），含 `available` / `frozen` |
| `consumer_offsets` | 事件消费位点（每市场 last_seq + last_hash）：幂等去重、缺口检测、哈希链锚点三合一 |
| `recon_reports` | 对账结果 |

### 对账（Reconcile）三层检查

1. **journal 平衡**：每个 journal 按资产求和必须为 0——钱不生不灭；
2. **投影一致**：`account_balances` 必须等于 `ledger_entries` 的重算汇总；
3. **偿付能力**：任何账户不允许负余额（系统 faucet 账户除外）。

消费端纪律与撮合侧同构：`consumer_offsets` 做 seq 连续性检查（缺口即 fail-stop 停机）、哈希链逐事件校验（断链即停机）；已知局限是引擎侧的暂停/停止类拒单不携带订单条款，对应冻结会留到对账时发现——这是有意取舍，由第 2 层对账兜底。

## 订单簿

> **出处说明**：订单簿的核心代码（撮合逻辑与数据结构）复制自开源项目
> [0x5487/matching-engine](https://github.com/0x5487/matching-engine)。
> 其中 `matching/protocol/`、`matching/structure/pooled_skiplist.go`、`matching/queue.go`
> 基本为原样拷贝（仅调整包路径与命名空间）；`orderbook.go`、`disruptor.go` 是在其上的扩展。
> 本项目在此基础上新增的部分：WAL 攒批与崩溃恢复、快照与两代轮转、SQLite 事件日志、账户与清结算。
> 注意：上游项目采用 **GPL v3** 协议，复制/衍生代码需遵守该协议约束。

### 数据结构

订单簿的顶层结构非常简单：`OrderBook` 就是**两个队列**——`bidQueue`（买方）和
`askQueue`（卖方）（`orderbook.go:75`）。其余数据结构都是围绕这两个队列衍生的。

每个队列（`queue.go`）内部是同一批订单的**三份索引**，各管一件事：

```text
queue（买单降序 / 卖单升序）
│
├── orderedPrices  PooledSkiplist   价格排序：跳表，O(log N) 定位最优价
│                                   买降序、卖升序 → 两边都取 Min() 即最优价
│
├── priceList      map[price]*priceUnit   O(1) 按价格定位档位
│                   └── priceUnit：该价位的订单 FIFO 双向链表（head/tail）
│                       + totalSize（档位总量）+ count（档位订单数）
│
└── orders         map[orderID]*Order     O(1) 按订单 ID 定位，支撑撤单/改单
```

- **价位内 FIFO**：同一价格的订单按到达时间排成双向链表，`priceUnit.head` 即该价位
  时间优先的队首；订单节点的 `Next/Prev` 是侵入式指针，配合 `sync.Pool`，热路径不为链表节点分配内存。
- **撮合方向**：撮合循环反复"查看对手方队列的 `Min()` 价位 → 弹出该价位队首订单"，
  这正是跳表 + 双向链表组合要优化的两个操作。
- **衍生读法**：`depth()` = 迭代跳表 + `priceList` 查档位汇总；FOK 流动性预扫描 =
  `priceIterator` 顺跳表逐档累加；快照 = 迭代跳表 + 遍历每档链表。

### 撮合逻辑

撮合按"一个订单类型一个 handler"组织，分派是两层 switch：

1. **按命令类型**（`executeCommand`）：PlaceOrder / CancelOrder / AmendOrder + 三个管理命令
   （Suspend / Resume / UpdateConfig），负责反序列化、市场状态检查后转给具体处理函数。
2. **按订单类型**（`placeOrder`）：Limit / Market / IOC / FOK / PostOnly 各一个 handler。

五个 handler 共享同一套撮合原语（队列操作、成交日志、冰山补单），结构都是三段式，
差别只在"剩余量政策"：前置检查（FOK 先算总量够不够、PostOnly 先查会不会立即成交）→
撮合循环（顺对手盘最优档往下吃）→ 剩余处理（Limit 挂簿；IOC/Market 剩余作废；
FOK 全成或全不碰；PostOnly 只挂不吃）。冰山单的显隐切换是横切逻辑，挂在 Limit 系路径上。

## 订单簿处理流程

订单以**异步**方式处理：公开 API 只做命令入队；结果通过发布的事件日志输出。

```text
调用方协程（多个）                     每个市场的消费者协程（单个）
───────────────────                     ─────────────────────────────────────

PlaceOrder / AmendOrder / CancelOrder
（engine.go）
        │
 将 Command 序列化（JSON/sonic）
        ▼
EnqueueCommand ──RingBuffer.Claim/Commit──► RingBuffer[InputEvent]（容量 32768）
        （无锁 MPSC，CAS + 自旋，                 │  消费者循环（busy-spin，
         满时背压）                                │  每批最多排空 1024 个事件）
                                                    ▼
                                            OrderBook.OnBatch
                                                    │
                                                    ├─ 1. SeqID 守卫（prepareCommand）：
                                                    │      分配 cmd.SeqID，
                                                    │      出现空洞 → 暂停市场，重复命令丢弃
                                                    │
                                                    ├─ 2. WAL AppendBatch + group commit
                                                    │      （见下文 WAL 流程）——在撮合之前；
                                                    │      整批必须先 durable
                                                    │
                                                    ├─ 3. executeCommand（按序）：
                                                    │      状态检查（Running/Suspended/Halted）
                                                    │      → placeOrder / cancelOrder / amendOrder
                                                    │
                                                    ├─ 4. 撮合循环：查看对手方最优价
                                                    │      （跳表 Min）→ 弹出 maker →
                                                    │      生成成交日志（maker 价格、TradeID）；
                                                    │      冰山单在队尾补单；
                                                    │      未成交订单挂入簿中（每价格 FIFO）
                                                    │
                                                    └─ 5. 通过 PublishLog 发布
                                                           []*OrderBookLog（落地端：
                                                           EventStore 拷贝后异步落 SQLite，
                                                           Memory/Discard 用于测试与基准）
```

值得了解的细节：

- **并发模型**：生产者是任意协程，通过 CAS 竞争环形槽位；订单簿的全部状态由每个市场唯一的消费者协程持有，因此簿内不需要任何锁。每个市场的全序由单消费者保证；跨市场没有全局定序器。
- **读写串行化**：`Depth`、`GetStats` 和 `TakeSnapshot` 作为查询事件进入同一个环形缓冲区，并通过响应通道应答，从而获得一致视图。
- **订单类型**：限价、市价（含按计价金额买入）、IOC、FOK（两阶段流动性预扫描）、Post-Only（会立即成交则拒绝），以及冰山单（主动吃单时是完整数量；挂账时才拆分为可见/隐藏部分；补单会失去队列优先级）。
- **订单簿状态机**：`Running` / `Suspended`（下单/改单被拒绝，撤单允许）/ `Halted`（全部拒绝）。WAL 失败会暂停市场。
- **关闭**：`MatchingEngine.Shutdown(ctx)` 拒绝新命令并并行排空每个订单簿的环形缓冲区；消费者退出前会把剩余事件全部处理完。

## 事件日志（SQLite）

`persistence/event_store.go` 把撮合引擎的事件流持久化为 SQLite 事件日志。`EventStore` 实现 `PublishLog` 接口，离开撮合引擎的事件最终落进 **`order_book_events` 表**——每一次状态变迁（new/match/cancel/amend/reject）一行，带序列号、双方订单 ID、拒绝原因和链式哈希。

落库是**异步**的：`Publish` 在发布边界把每条事件拷成独立的 `eventRecord`（池化的 log 对象随即回收，拷贝同时就是"内部事件 → 存储记录"的翻译层），经 channel 交给独立写盘协程，攒批后单事务写入（满 1000 条或 2ms 先到先刷）。撮合热路径因此只付一次拷贝 + 一次 channel 发送。异步之所以安全，是因为事件是**派生流**：crash 丢掉的尾部会由 WAL replay 原样重生成，幂等键自动兜住重叠区。

顺序依据是 `(symbol, seq_id)` 而不是自增 `id`：`seq_id` 在簿的单线程消费协程里分配、严格递增，哈希链是第二重保证；channel FIFO + 单生产者 + 单写盘协程使插入顺序天然与 `seq_id` 一致，但 `id` 只是实现细节，不作为契约。

定位：这张表是订单簿域的**事实源**（source of truth）。订单当前状态、账户余额这类"现在是什么"的数据都属于下游投影——可以由事件流推导、随时重建，因此本仓库不再保存订单状态表；需要查询能力的下游（如订单服务）应当消费事件流、维护自己的读模型。

### 幂等消费与事件哈希链

崩溃恢复时 replay 会**重新发布**事件流，因此下游消费必须幂等。这里用两个机制保证：

- **唯一键去重**：`order_book_events` 上有 `UNIQUE(symbol, seq_id)`——`seq_id` 是每市场严格递增的事件序号。replay 重发的事件撞键即跳过：事件日志不双写。
- **哈希链比对**：每条事件携带 `PrevHash` / `Hash`，规则为 `Hash = FNV1a(PrevHash, 语义内容)`，`PrevHash` 是同市场上一条事件的 `Hash`（创世为 0）。撞键去重时顺手比对库存 hash 与新事件 hash，不等则计为分歧（`EventStore.MismatchCount`）；任何少发/多发/乱序/内容漂移都会断链。`CreatedAt` 等 wall-clock 字段刻意不参与哈希——哈希输入只含确定性语义字段，保证 replay 产出与原始运行逐字节一致。所有事件发布都经过 `OrderBook.publish` 这个唯一收口滚链。

## WAL 流程

WAL 位于 `persistence/wal.go`。只有**一条写入路径**：所有生产者——包括每个订单簿的消费者协程——都经由 `WALEngine.AppendBatch` 和基于 channel 的 group committer 写入。

### 并发管理与流水线

```mermaid
flowchart TD
    subgraph Producers["生产者协程（任意数量）"]
        OB["OrderBook 消费者<br/>（热路径，按市场）"]
        FL["Flush()<br/>强制刷盘"]
    end

    subgraph Engine["WALEngine"]
        BC["batchChan<br/>chan *WriteTask（容量 100000）"]
        STOP["stopChan（由 Close 关闭）"]

        subgraph GC["Group Committer 协程（单个）"]
            SEL{"select"}
            GATHER["攒批：<br/>最多 MaxBatchSize = 1000 条<br/>或 MaxFlushDelay = 1 ms"]
            RB["grocksdb.WriteBatch<br/>+ pendingTasks"]
            WRITE["db.Write(wo, batch)<br/>wo.Sync = false"]
            FLUSH["db.FlushWAL(true)"]
            ACK["结果扇出：<br/>每个批次任务一个 Done channel"]
        end
    end

    DB[("RocksDB<br/>手动 WAL flush<br/>WALBytesPerSync = 64KB")]

    OB -->|"AppendBatch([]WALRecord)<br/>阻塞到 durable，<br/>入队超时 100 ms"| BC
    FL -->|"isFlush 任务"| BC

    BC --> SEL
    STOP -->|"Close()：close(stopChan)"| SEL
    SEL -->|"收到批次任务"| GATHER
    GATHER --> RB
    SEL -->|"stopChan 关闭：<br/>排空剩余任务，最后一次刷盘，退出"| RB
    RB --> WRITE --> FLUSH --> ACK
    WRITE --> DB
    FLUSH --> DB

    ACK -->|"每批次一个 err"| OB
```

### 工作原理

1. **热路径（统一）**：订单簿消费者从自己的环形缓冲区排空一批命令，序列化为 `[]WALRecord`，调用 `AppendBatch`——它会阻塞到 group committer 把整批 fsync 完成。之后命令才按序参与撮合。这让"先落 WAL 再撮合"严格成立：一条命令在 durable 之前绝不会被撮合。查询事件充当屏障——挂起的命令会先落盘并执行完，查询才被应答，因此读到的始终是一致视图。

   **Key 格式**：WAL key 是 `(marketID, seqID)` 复合 key——`[2 字节大端 marketID 长度][marketID 字节][8 字节大端 seqID]`。由于 SeqID 是按订单簿而非全局分配的，市场前缀让每个市场在共享的 RocksDB 实例内拥有自己有序的 keyspace，避免跨市场 key 冲突。

2. **基于 channel 的 group committer**：`WALEngine.startGroupCommitter` 运行单个协程排空 `batchChan`（容量 100,000）：

   - 任务粒度是一次 `AppendBatch` 调用（一组记录），每个任务带一个 `Done` channel——按批次确认，而不是按记录确认。
   - 攒批：批次首条任务到达后，committer 持续收集，直到 **MaxBatchSize = 1000 条**或 **MaxFlushDelay = 1 ms** 先到为准。
   - 一次刷盘 = `db.Write`（`Sync=false`）+ `db.FlushWAL(true)`，然后结果扇出到所有等待的 `Done` channel。一批要么全部落盘，要么全部失败（单个 `WriteBatch`，单次刷盘）。
   - `Flush()` 入队一个标记任务，强制刷出所有挂起批次并等待完成——供测试和优雅关闭使用。
   - 背压：channel 满时生产者 100 ms 后超时（`ErrWALTimeout`）。
   - 刷盘统计（次数、平均/最小/最大耗时、每次刷盘的命令数）记录在 `WALFlushStats` 中。

3. **RocksDB 配置**：手动 WAL flush 模式，`WALBytesPerSync = 64KB`（RocksDB 每写满 64KB 主动 sync 一次 WAL 文件），单个日志文件最大 256MB，保留 2 个日志文件，单次写入不 fsync——持久性来自显式的 group-commit 刷盘。

4. **关闭**：`MatchingEngine.Shutdown` 先排空每个订单簿的环形缓冲区——由于 `AppendBatch` 阻塞到 durable，此时所有已撮合命令都已落盘。`Close()` 随后关闭 `stopChan`；committer 排空所有剩余任务，执行最后一次刷盘后退出。关闭流程通过 `WaitGroup` 等待 committer 结束，然后才关闭 DB。

5. **恢复**：`ReadLogs(marketID, lastProcessedSeq, handler)`、`ReadRange(marketID, start, end)` 和 `LastOffset(marketID)` 支持按市场重放，通过对各市场 keyspace 的前缀定界迭代实现。`RestoreFromSnapshot` 之后，引擎对每个恢复的订单簿分别重放：该市场 `SeqID > book.LastCmdSeqID()` 的记录经由专用的 `ReplayCommand` 入口重新进入——**重放只重建状态，不再写 WAL**（记录本已 durable，重写只会产生重复），而 `prepareCommand` 的 SeqID 顺序检查在重放时照常生效（重复丢弃、空洞暂停市场）。重放遇到第一条无法解码或无法路由的记录会立即失败（绝不静默跳过），且 `RestoreFromSnapshot` 只有在每个恢复的订单簿都处理完各自的重放命令后才返回——每个簿通过其环形缓冲区上的一次按序屏障查询来排空。

   重放结束后还有两道硬校验，任一不过即拒绝启动：**完整性断言** `lastCmdSeqID == WAL 中实际读到的最大 seq`（兜住"有命令被跳过"，如 seq 空洞）；**链头比对**——若事件落地端实现了 `LastEventHash`（`EventStore` 即如此），先 `Flush` 排空其异步写盘队列，再比对库存事件链头与 replay 滚出的链头，不等说明事件流与原始运行不一致。快照中的 `EventChainHash` 字段是 replay 滚链的锚点。

### Crash 注入恢复测试

`matching/crash_recovery_test.go` 在随机化之前先回答了一个更根本的问题：恢复正确性取决于 **crash 点与快照的相对位置、事件形态覆盖、重复 replay 的幂等**，与订单数量无关。因此 harness 用一条覆盖全部事件形态的固定脚本（11 条命令 → 14 条事件：挂单 / 部分成交 / IOC 剩余拒单 / 撤单 / 改单重挂 / maker 价成交 / 市价按预算），在多个 crash/快照组合下运行，并与无 crash 的 reference 运行对比最终状态：

- **对比面**：订单簿深度（按值渲染）、`lastCmdSeqID`、事件日志逐行内容、事件哈希链头；
- **场景矩阵**：空快照+中途 crash（全量 replay）、快照+尾部 replay、crash 紧挨快照（尾部为空）、中段快照+crash；
- **幂等验证**：每个场景收尾再纯恢复一次——事件不重复（唯一键去重）、链头原地不变、`MismatchCount` 为 0。

实现手段：命令逐条下发 + 屏障查询（`GetStats` 与命令共享环形缓冲区，查询返回即此前命令全部 durable 且撮合完毕），crash 在命令边界模拟。进程内无法真杀进程，但 `AppendBatch` 先于撮合提交，命令边界上的停止与崩溃在数据面上等价——真实崩溃额外丢失的只是尚未提交 WAL 的命令，那部分本就由客户端重试兜底（见持久化契约）。

### WAL 当前状态

WAL 层**尚未完成**——README 描述的是当前状态，本节会随演进更新。

已知缺口：

- `WALEngine.Close()` 不是幂等的（调用两次会 panic）；引擎关闭不会自动 flush/close WAL——调用方必须显式执行（`main.go` 展示了预期顺序：`engine.Shutdown` → `walEngine.Close()`）。
- `RingBuffer.SupportRecover()` 是未实现的桩；`EngineManager` 和 `common/models.go` 中的 HA 脚手架是占位代码。

## 持久化契约

- 一条命令只有在 WAL `AppendBatch` 返回 nil（即 group commit——`db.Write` + `FlushWAL(true)`——已完成）后才被视为已提交。
- 撮合引擎绝不在 WAL 提交前修改内存中的订单簿状态：`executeCommand` 严格在包含该命令的批次 durable 之后运行。
- 如果 `AppendBatch` 返回错误或超时，市场会被暂停，受影响的命令被丢弃。
- 进程崩溃重启后，所有已提交命令恰好生效一次：恢复流程加载最新快照，然后从快照记录的 `LastCmdSeqID` 开始重放各市场的 WAL；重放的命令保留原始 SeqID 并走专用的 `ReplayCommand` 入口——只重建状态、不再写 WAL，且重复命令会被 `prepareCommand` 的 SeqID 守卫丢弃。注意这要求宿主在启动时调用 `RestoreFromSnapshot`——演示用的 `main.go` 还没有接线。
- 重放产生的事件可以被安全地重复发布：下游 `EventStore` 按 `(symbol, seq_id)` 唯一键幂等消费，并用事件哈希链校验内容与原始运行一致；链头不一致或 seq 不连续都会让恢复直接失败，而不是带着错误状态上线。
- 崩溃前已入队但尚未 WAL 提交的命令可能丢失，必须由客户端重试。公开 API（`PlaceOrder`/`AmendOrder`/`CancelOrder`）在入队后即返回，而不是在提交后返回，因此客户端必须使用幂等的订单 ID 重试。

## 依赖

- [grocksdb](https://github.com/linxGnu/grocksdb) — RocksDB 绑定（需要 RocksDB C++ 库）
- [udecimal](https://github.com/govalues/udecimal) — 定点十进制数，用于价格和数量
- [sonic](https://github.com/bytedance/sonic) — JSON 序列化
- [testify](https://github.com/stretchr/testify) — 测试
- SQLite（`github.com/mattn/go-sqlite3`）— 事件日志与账户账本的存储
