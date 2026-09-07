# orderbook-wal-lab

这是一个在开源撮合引擎 [0x5487/matching-engine](https://github.com/0x5487/matching-engine) 基础上扩展的实验项目（lab），用 Go 实现单节点、多市场订单簿撮合。撮合核心来自上游；本项目主要新增可靠性与下游业务投影能力，重点验证：命令 WAL 持久化与崩溃恢复、事件日志、复式记账账户、事件驱动分析。

撮合逻辑覆盖了常见订单类型——核心是限价订单簿，并扩展支持市价单、IOC、FOK、Post-Only 与冰山单；但整体仍是 lab 项目：WAL、恢复、账户、分析等模块用于验证架构思路，尚未按生产系统标准收敛（见 [当前限制](#当前限制)）。

核心特性：

- **先落 WAL 再撮合**——每条命令先经组提交（group commit）持久化到 RocksDB，然后才参与撮合。
- **快照 + WAL 重放**——带 CRC32 校验的时间点快照，两代轮转取最新有效代；快照除订单簿状态外还记录 `LastCmdSeqID` 与事件链头 `EventChainHash`，用于恢复后校验重放一致性。
- **撮合核心路径尽量减少分配**——订单/命令/日志使用 `sync.Pool`，价格档位使用池化跳表（这里的 arena 指项目内部实现的数组式对象池，不是 Go runtime 的 experimental arena）。
- **订单簿事件日志**——将撮合事件持久化到 SQLite，形成可审计、可重放的事件日志，作为下游投影、账户与分析的事实源。
- **复式记账账户与清结算**——独立 `accounts` 包：TCC 三态（网关预冻结 → 成交事件结算 → 撤单/拒单解冻）、seq 缺口与哈希链失败即停（fail-stop）、三层对账。
- **归因分析 Agent**——独立 `analytics` 包：事件流沉淀分钟级统计与盘口快照，LLM 只提案执行计划，代码负责校验、执行与数字传递，详见 [docs/analytics-agent.md](docs/analytics-agent.md)。

## 总架构

```text
  Client API          accounts                     ┌──────────────── MatchingEngine ────────────────┐
 （PlaceOrder /     ┌───────────┐ 预冻结通过后转发  │  每个市场：独立环形缓冲区（RingBuffer）        │
  CancelOrder / ──► │  Gateway  │ ───────────────► │  + 单消费者撮合协程，订单簿状态无锁            │
  AmendOrder…）     │（预冻结资金）│                  │                                                │
                    └───────────┘                  │   EnqueueCommand ──► RingBuffer ──► OnBatch    │
                                                   └───────────────────┬──────────────────┬─────────┘
                                                                       │                  │
                                                        先持久化，后撮合 │                  │ 撮合产生的事件
                                                                       ▼                  ▼
                                                            WAL（RocksDB，组提交）     Relay（事件扇出管道）
                                                            所有市场共享一个实例，       ├─► EventStore（SQLite 事件日志）
                                                            按 marketID+seqID 分 keyspace ├─► accounts Stream ──► Ledger（结算/解冻）
                                                                       ▲                 └─► analytics Stream ──► Aggregator ──► Agent
                                                                       │
                                                        恢复：加载最新有效快照 → 按市场重放 WAL（ReplayCommand）
```

要点：

- **无锁 MPSC（多生产者、单消费者）环形缓冲区**：多个调用方可并发入队；每个市场只有一个消费者协程修改订单簿状态，因此簿内不需要任何锁。每个市场的全序由单消费者保证；跨市场没有全局定序器。
- **环形缓冲区按市场隔离，WAL 全局共享**：每个市场有独立 RingBuffer 和撮合协程；所有市场共享一个 RocksDB WAL 实例，通过 `marketID + seqID` 复合 key 隔离 keyspace。
- **热路径的界定**：本文中的"撮合热路径"指订单簿单消费者协程中的命令处理、撮合与事件生成，不包括 SQLite 下游的异步写入（事件日志、账户、分析都在热路径之外异步消费）。
- **账户模块与清结算的边界**：账户模块负责余额、冻结与复式流水；清结算指根据成交/撤单/拒单事件，把冻结资金转为成交划转或释放。两者都在引擎之外，由事件流驱动。

## 许可证与上游来源

订单簿的核心代码（撮合逻辑与数据结构）复制自开源项目
[0x5487/matching-engine](https://github.com/0x5487/matching-engine)：`matching/protocol/`、
`matching/queue.go`、`matching/structure/pooled_skiplist.go` 等基本为原样拷贝（仅调整包路径与命名空间），
`orderbook.go`、`disruptor.go` 是在其上的扩展。

本项目在此之上新增：WAL 接线与崩溃恢复、快照与两代轮转、SQLite 事件日志与扇出管道、
复式记账账户、分析投影与归因 Agent。

**上游项目采用 GPL v3 协议。** 本项目包含其派生代码，整体分发需要遵守 GPL v3；
若用于商业或闭源场景，请先评估许可证影响。

## 构建与测试

### 环境要求

- Go 1.23+
- **CGO 必须开启**（`grocksdb` 与 `mattn/go-sqlite3` 都是 CGO 绑定）
- RocksDB C++ 库与 SQLite3 开发库
  - macOS：`brew install rocksdb`（SQLite3 系统自带）
  - Ubuntu/Debian：`sudo apt-get install librocksdb-dev libsnappy-dev zlib1g-dev libbz2-dev liblz4-dev libzstd-dev libsqlite3-dev`

```bash
go build ./...

# 核心测试（撮合、WAL、账户）
go test ./matching/... ./persistence/... ./accounts/...

# 分析模块测试（默认使用脚本化 mock LLM，离线可跑，无需外部配置；
# 真实 LLM 冒烟测试默认跳过，设 ANALYTICS_EVAL_LIVE=1 并配置 ANALYTICS_LLM_* 后启用）
go test ./analytics/...

# 基准测试（撮合、WAL、LLRB 与跳表对比；在 bench build tag 之下）
go test -tags bench -bench=. -benchmem ./matching/...
```

## 项目结构

```text
orderbook-wal-lab/
├── main.go            # 演示入口（非生产启动器）：只展示引擎、WAL 与市场创建的基本接线；
│                      #   完整恢复、下游启动顺序与生产化生命周期由宿主负责
├── common/            # 共享模型（Order、InputEvent）、哨兵错误、全局日志
├── matching/          # 撮合引擎：Disruptor 风格环形缓冲区、订单簿 actor、撮合、快照
├── orderlog/          # 订单簿事件定义与扇出管道（Relay）
├── persistence/       # 命令 WAL（RocksDB）与订单簿事件日志（SQLite）
├── accounts/          # 复式记账账户与清结算：TCC、fail-stop 消费、三层对账
└── analytics/         # 分析投影（分钟级统计、盘口快照）与归因 Agent
```

文件级说明见 [docs/architecture.md](docs/architecture.md)；各模块详细设计见
[docs/orderbook.md](docs/orderbook.md)、[docs/wal.md](docs/wal.md)、
[docs/accounts.md](docs/accounts.md)、[docs/analytics-agent.md](docs/analytics-agent.md)。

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
                                                    │      分配 cmd.SeqID；
                                                    │      重复命令丢弃，出现空洞暂停市场
                                                    │
                                                    ├─ 2. WAL AppendBatch + 组提交
                                                    │      ——在撮合之前；整批必须先 durable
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
                                                           EventStore 拷贝后异步写 SQLite，
                                                           Memory/Discard 用于测试与基准）
```

补充说明：

- **SeqID 守卫的适用场景**：正常运行中 SeqID 由单消费者协程分配，理论上不会出现空洞；空洞检查主要用于防御恢复重放、数据损坏或错误注入场景。
- **管理命令**：Suspend / Resume / UpdateConfig 与普通订单命令一样进入环形缓冲区、分配 SeqID 并写 WAL，恢复时随重放重建市场状态。例外是 CreateMarket——它由引擎同步处理、不写 WAL（见 [当前限制](#当前限制)）。
- **订单簿状态机**：`Running` / `Suspended`（下单/改单被拒绝，撤单允许）/ `Halted`（全部拒绝）。WAL 失败会暂停市场。
- **关闭**：`MatchingEngine.Shutdown(ctx)` 拒绝新命令并并行排空每个订单簿的环形缓冲区；消费者退出前会把剩余事件全部处理完。注意 Shutdown 只保证撮合输入排空与 WAL durable，**下游的 EventStore / Stream 需要单独 Flush/Close**，确保异步写盘队列排空。

### 屏障语义

`Depth` / `GetStats` / `TakeSnapshot` 查询也作为事件进入同一个环形缓冲区，因此它们天然排在此前入队的所有命令之后；查询被应答时，代表此前命令已经全部 durable 且撮合完成——读到的是一致视图。恢复流程也利用这一点确认重放已排空。

### 提交语义（调用方必读）

- `PlaceOrder` 等 API 返回 **nil 只代表命令已进入内存队列**，不代表已 WAL 提交或撮合成功；业务方必须通过事件流确认最终结果（accepted / rejected / matched）。
- 崩溃前已入队但尚未 WAL 提交的命令可能丢失，必须由客户端重试。**建议以 orderID 作为业务幂等键**：重试时保持相同订单 ID，通过订单事件判断是否已被接受/拒绝/成交，避免重复下单。
- 如果 WAL 提交失败，市场会被暂停，受影响的命令被丢弃且**不保证产生拒单事件**；调用方需要通过 API 错误、市场状态查询与超时重试策略处理。

## WAL 与崩溃恢复

只有**一条写入路径**：所有命令经 `WALEngine.AppendBatch` 提交，由组提交协程统一刷盘。

```text
订单簿消费者（每市场）                Group Committer（单协程）
        │                                    │
        ├─ AppendBatch([]WALRecord) ──► batchChan ──► 攒批（≤1000 条 或 ≤1ms）
        │   （阻塞到 durable）                     │
        │                                          ▼
        │                              db.Write（Sync=false）
        │                              → FlushWAL(true)（fsync）
        │                                          │
        ◄──── 每批次一个 err（ACK） ◄───────────────┘
             ACK 只在 FlushWAL(true) 成功后返回
```

**持久化契约**：

- 一条命令只有在 `AppendBatch` 返回 nil（即组提交完成）后才被视为已提交；撮合引擎绝不在 WAL 提交前修改订单簿内存状态。
- `WALBytesPerSync = 64KB` 只是 RocksDB 的后台周期性同步优化，**不作为提交确认依据**；提交确认以组提交中显式 `FlushWAL(true)` 返回为准。
- 崩溃重启后，所有已提交命令恰好生效一次：加载最新快照，然后从快照记录的 `LastCmdSeqID` 之后重放 WAL（`ReplayCommand` 入口，不重写 WAL）。

**恢复流程**：

```text
启动
  │
  ▼
加载最新有效快照（CRC 校验失败则自动回退上一代）
  │
  ▼
对每个市场：读取 seq > 快照 LastCmdSeqID 的 WAL 记录
  │
  ▼
ReplayCommand 重放（不写 WAL；屏障查询确认重放排空）
  │
  ▼
Flush EventStore → 比对 lastCmdSeqID 与事件链头（EventChainHash）
  │
  ├─ 一致 ──► 启动成功
  └─ 不一致 ──► fail-stop，拒绝带着错误状态上线
```

关于重放的精确语义：`ReplayCommand` 不重写 WAL；它会重建订单簿并**重新发布事件**。账户和分析下游会收到重复事件，必须依靠 seq/哈希链幂等消费来避免重复副作用。

组提交细节、RocksDB 配置、恢复的两道硬校验、crash 注入恢复测试，见 [docs/wal.md](docs/wal.md)。

## 事件日志与下游投影

`persistence/event_store.go` 把撮合事件流持久化为 SQLite 事件日志（`order_book_events` 表，每一次状态变迁一行，带序列号与链式哈希）。事实源按域分层，互不越界：

- **命令 WAL**：命令侧恢复源，用于重建撮合状态；
- **`order_book_events`**：订单簿事件事实源，用于下游投影、审计、账户和分析；
- 订单域的查询状态（盘口、订单状态）可由订单簿事件投影得到；账户域中 `ledger_entries` 是账户事实源，`account_balances` 是由流水派生的余额投影，不由订单簿事件表充当余额真相；
- **订单簿内存状态的崩溃恢复以快照 + 命令 WAL 为准**，不从 SQLite 事件日志恢复。

落库是**异步**的：`Relay` 先调用 `EventStore.Publish` 把每条事件拷贝成独立记录、并入 SQLite 写入队列（**这不等于 SQLite 事务已提交**），随后再投递各下游接收器（Sink）；写盘协程攒批后单事务写入。异步之所以安全，是因为事件是派生流：崩溃丢掉的尾部会由 WAL 重放重新发布，幂等键 `UNIQUE(symbol, seq_id)` 兜住重叠区，哈希链检测内容漂移。

顺序保证以市场为界：单个市场内事件由订单簿单消费者按 SeqID 发布，同市场顺序稳定；**跨市场不承诺全局顺序**，查询与校验应以 `(symbol, seq_id)` 为准。

哈希链规则为 `Hash = FNV1a(PrevHash, 语义内容)`。它用于检测重放一致性与意外数据漂移，**不用于密码学安全、防篡改或外部审计签名**。

## 账户与清结算（accounts/）

`accounts/` 是订单流之外的第二条业务线：**钱的正确性**。账户模块负责余额、冻结与复式流水；清结算指根据成交/撤单/拒单事件，把冻结资金转为成交划转或释放。整体按 TCC 语义组织，但跑在有序事件流上：

```text
Try:     下单网关（Gateway.PlaceOrder）在命令进引擎之前预冻结资金
         买单冻结 quote（price*size），卖单冻结 base（size），市价买按 quote_size 冻结预算
Confirm: 撮合产生的成交事件驱动结算——买方冻结按订单价释放，
         成交价的金额转给卖方，价格改善部分立即退回可用
         （例：买单按 100 冻结，实际以 maker 价 98 成交，
              则 98 支付给卖方，差额 2 从 frozen 退回 available）
Cancel:  撤单 / 拒单事件释放订单的剩余冻结（由流水聚合推导，不需要冻结单据表）
```

消费端纪律与撮合侧同构：`consumer_offsets` 按市场维护 `last_seq + last_hash`，做幂等去重、缺口检测与哈希链校验。注意 **fail-stop 是全局粒度**：任一市场发现缺口或断链，整个 Ledger 停止消费（不做单市场隔离）；halt 状态不持久化，重启进程即运维介入路径。

表设计、三层对账与已知取舍见 [docs/accounts.md](docs/accounts.md)。

## 分析与归因 Agent（analytics/）

`analytics/` 是事件流的第二条下游（与账户平级）：

- **输入**：与账户同源——`Relay` 扇出的订单簿事件流；
- **输出**：分钟级统计表、盘口质量快照（影子表，可从事件日志重建），以及一个自然语言归因 Agent 的回答；
- **可靠性约束**：Aggregator 消费做幂等/缺口/哈希链校验，失败即停；Agent 侧 LLM 只提案执行计划，代码负责静态校验、执行与数字传递，结论数字必须可追溯到查询结果。

定位、数据链路、执行计划与校验、评测体系的完整说明见 [docs/analytics-agent.md](docs/analytics-agent.md)。

## 术语表

| 术语 | 含义 |
|---|---|
| 命令 WAL（Command WAL） | 命令侧恢复源：崩溃后重建撮合状态的依据 |
| 事件日志（Event log） | `order_book_events`：订单簿事件事实源，供下游投影与审计 |
| 投影（Projection） | 由事件流推导、可随时重建的读模型（如统计表、盘口快照） |
| 复式流水（Ledger entries） | 账户域事实源：所有余额变化的唯一真相 |
| 组提交（Group commit） | 多批命令合并为一次 fsync 的 WAL 刷盘机制 |
| 哈希链（Hash chain） | 事件逐条链接的一致性校验（FNV1a，非密码学用途） |
| 失败即停（Fail-stop） | 检测到 seq 缺口或哈希断链后拒绝继续运行，而不是带病工作 |
| 下游接收器（Sink） | `Relay` 扇出的事件投递目标（账户流、分析流等） |
| 屏障（Barrier） | 查询事件与命令共享同一队列，查询返回即此前命令全部完成 |

## 当前限制

本项目是 lab，以下缺口是有意保留或尚未收敛的，**均非生产可接受状态**：

- **CreateMarket 不写 WAL**：它由引擎同步处理（不进环形缓冲区、不分配 SeqID）。上次快照之后新建的市场在崩溃后不会被恢复，其 WAL 记录也无法路由——恢复会直接失败。Suspend/Resume/UpdateConfig 无此问题。
- **部分拒单导致冻结泄漏**：引擎侧的暂停/停止类拒单不携带原始订单条款，账户侧无法立即精确解冻，只能由对账（第 2 层）发现并人工/补偿处理。
- **恢复接线缺失**：`main.go` 只是演示入口，未调用 `RestoreFromSnapshot`；生产化生命周期（恢复 → 下游 flush → 上线）需宿主负责。
- **WAL 关闭不幂等**：`WALEngine.Close()` 调用两次会 panic；引擎关闭不会自动关闭 WAL，调用方必须显式执行（`engine.Shutdown` → `walEngine.Close()`）。
- **EventStore 异步落盘需显式收尾**：引擎 Shutdown 不保证 SQLite 事件全部落盘，下游需要单独 `Flush`/`Close`。
- **占位代码**：`RingBuffer.SupportRecover()` 是未实现的桩；`EngineManager` 与 `common/models.go` 中的 HA 脚手架、`matching/consumer.go`、`matching/skiplist.go` 均为占位/注释桩。
- **分析 Agent 无服务入口**：目前只能在测试中被构造，暂无 HTTP/CLI 接口。

## 依赖

- [grocksdb](https://github.com/linxGnu/grocksdb) — RocksDB 绑定（CGO，需要 RocksDB C++ 库）
- [udecimal](https://github.com/govalues/udecimal) — 定点十进制数，用于价格和数量
- [sonic](https://github.com/bytedance/sonic) — JSON 序列化
- [testify](https://github.com/stretchr/testify) — 测试
- SQLite（`github.com/mattn/go-sqlite3`，CGO）— 事件日志与账户账本的存储
