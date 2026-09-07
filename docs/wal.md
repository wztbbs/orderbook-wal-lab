# WAL 详细设计

命令 WAL 位于 `persistence/wal.go`，用 RocksDB 实现。只有**一条写入路径**：所有生产者
——包括每个订单簿的消费者协程——都经由 `WALEngine.AppendBatch` 和基于 channel 的
组提交（group commit）协程写入。

本文是 README「WAL 与崩溃恢复」一节的展开版，覆盖组提交细节、RocksDB 配置、
恢复校验与 crash 注入测试。

## 并发管理与流水线

```mermaid
flowchart TD
    subgraph Producers["生产者协程（任意数量）"]
        OB["OrderBook 消费者<br/>（热路径，按市场）"]
        FL["Flush()<br/>强制刷盘"]
    end

    subgraph Engine["WALEngine"]
        BC["batchChan<br/>chan *WriteTask（容量 100000）"]
        STOP["stopChan（由 Close 关闭）"]

        subgraph GC["groupCommitter 协程（单个）"]
            SEL{"select"}
            GATHER["攒批：<br/>最多 MaxBatchSize = 1000 条<br/>或 MaxFlushDelay = 1 ms"]
            RB["grocksdb.WriteBatch<br/>+ pendingTasks"]
            WRITE["db.Write(wo, batch)<br/>wo.Sync = false<br/>（写入 RocksDB WAL buffer / memtable，<br/>此时尚未 durable）"]
            FLUSH["db.FlushWAL(true)<br/>（fsync WAL，durable 边界）"]
            ACK["结果扇出：<br/>每个批次任务一个 Done channel<br/>ACK 只在 FlushWAL(true) 成功后返回"]
        end
    end

    DB[("RocksDB<br/>手动 WAL flush 模式")]

    OB -->|"AppendBatch([]WALRecord)<br/>阻塞到 durable，<br/>入队超时 100 ms"| BC
    FL -->|"isFlush 任务"| BC

    BC --> SEL
    STOP -->|"Close()：close(stopChan)"| SEL
    SEL -->|"收到批次任务"| GATHER
    GATHER --> RB
    SEL -->|"stopChan 关闭：<br/>排空剩余任务，最后一次刷盘，退出"| RB
    RB --> WRITE --> FLUSH --> ACK
    FLUSH --> DB

    ACK -->|"每批次一个 err"| OB
```

两个容易误读的点：

1. **`db.Write` 不等于 durable**：`Write` 只把 WriteBatch 追加进 RocksDB 的 WAL buffer
   和 memtable（`Sync=false`）；durable 边界是随后的 `FlushWAL(true)`（fsync）。
   ACK 只在 `FlushWAL(true)` 成功后才扇出给等待方。
2. **`WALBytesPerSync = 64KB` 不是提交确认依据**：它是 RocksDB 的后台周期性同步优化
   （每写满 64KB 主动 sync 一次 WAL 文件），只是两次显式刷盘之间的保险丝；
   本项目的提交确认永远以组提交中显式 `FlushWAL(true)` 返回为准。

## 工作原理

### 1. 热路径（统一入口）

订单簿消费者从自己的环形缓冲区排空一批命令，序列化为 `[]WALRecord`，调用
`AppendBatch`——它会阻塞到组提交协程把整批 fsync 完成。之后命令才按序参与撮合。
这让"先落 WAL 再撮合"严格成立：一条命令在 durable 之前绝不会被撮合。
查询事件充当屏障——挂起的命令会先落盘并执行完，查询才被应答（见 README「屏障语义」）。

**Key 格式**：WAL key 是 `(marketID, seqID)` 复合 key——
`[2 字节大端 marketID 长度][marketID 字节][8 字节大端 seqID]`。
由于 SeqID 是按订单簿而非全局分配的，市场前缀让每个市场在共享的 RocksDB 实例内
拥有自己有序的 keyspace，避免跨市场 key 冲突。

### 2. 组提交协程（groupCommitter）

`startGroupCommitter` 组装一个 `groupCommitter` 状态机并在单协程上运行
（`run` 主循环 → `gather` 攒批 → `flush` 落盘 → `shutdownDrain` 收尾）：

- 任务粒度是一次 `AppendBatch` 调用（一组记录），每个任务带一个 `Done` channel——
  按批次确认，而不是按记录确认。
- 攒批：批次首条任务到达后，committer 持续收集，直到 **MaxBatchSize = 1000 条**或
  **MaxFlushDelay = 1 ms** 先到为准。
- 一次刷盘 = `db.Write`（`Sync=false`）+ `db.FlushWAL(true)`，然后结果扇出到所有
  等待的 `Done` channel。一批要么全部落盘，要么全部失败（单个 WriteBatch，单次刷盘）。
- `Flush()` 入队一个标记任务（isFlush），强制刷出所有挂起批次并等待完成——
  供测试和优雅关闭使用。
- 背压：channel 满时生产者 100 ms 后超时（`ErrWALTimeout`）。
- 刷盘统计（次数、平均/最小/最大耗时、每次刷盘的命令数）记录在 `WALFlushStats` 中。

### 3. RocksDB 配置

| 配置 | 值 | 作用 |
|---|---|---|
| `SetManualWALFlush(true)` | — | WAL 刷盘由组提交显式控制 |
| `wo.SetSync(false)` | — | 单次写入不 fsync，持久性来自组提交的 `FlushWAL(true)` |
| `SetWALBytesPerSync(64KB)` | 64KB | 后台周期性 sync 保险丝（见上文，非提交依据） |
| `SetMaxLogFileSize(256MB)` | 256MB | 触发 WAL 文件切换的大小 |
| `SetKeepLogFileNum(2)` | 2 | 保留的 WAL 文件数 |
| `SetWriteBufferSize(64MB)` | 64MB | memtable 大小（影响 SST flush 频率，与持久性无关） |
| `SetUseFsync(false)` | — | 用 `fdatasync` 而非 `fsync`，省掉元数据同步开销 |

### 4. 关闭

`MatchingEngine.Shutdown` 先排空每个订单簿的环形缓冲区——由于 `AppendBatch`
阻塞到 durable，此时所有已撮合命令都已落盘。`Close()` 随后关闭 `stopChan`；
committer 排空所有剩余任务，执行最后一次刷盘后退出。关闭流程通过 `WaitGroup`
等待 committer 结束，然后才关闭 DB。

注意：引擎 Shutdown 只覆盖到 WAL durable 为止。下游的 EventStore（SQLite 事件日志）
是异步写盘，需要单独 `Flush()`/`Close()` 确保其队列排空。

## 快照

快照与 WAL 重放配合完成恢复（`matching/snapshot.go`、`matching/engine.go`）：

- **内容**：除订单簿状态外，快照还记录 `LastCmdSeqID`（恢复的重放起点）与事件链头
  `EventChainHash`（恢复后校验重放产生的事件流是否与快照时一致的锚点）。
- **两代轮转**：`snapshot.0/` / `snapshot.1/` 交替写入，恢复时取最新有效代。
  如果最新代写入过程中崩溃或 CRC32 校验失败，自动回退到上一代有效快照，
  再从对应的 `LastCmdSeqID` 之后重放 WAL。
- **文件格式**：分段 + footer 布局，CRC32 校验，写临时目录后原子 rename。

## 恢复流程

```text
启动
  │
  ▼
加载最新有效快照（CRC 校验失败则自动回退上一代）
  │
  ▼
对每个市场：ReadLogs 读取 seq > 快照 LastCmdSeqID 的 WAL 记录
  │
  ▼
ReplayCommand 重放（不写 WAL；保留原始 SeqID；
  │                prepareCommand 的顺序检查照常生效：重复丢弃、空洞暂停市场）
  ▼
屏障查询（GetStats 共享环形缓冲区）确认该市场重放已排空
  │
  ▼
Flush EventStore 排空异步写盘队列
  │
  ▼
两道硬校验：
  ├─ 完整性断言：lastCmdSeqID == WAL 中实际读到的最大 seq
  └─ 链头比对：库存事件链头 == replay 滚出的链头（EventChainHash 为锚点）
  │
  ├─ 全部通过 ──► 启动成功
  └─ 任一失败 ──► fail-stop，拒绝带着错误状态上线
```

要点：

- **重放只重建状态，不再写 WAL**——记录本已 durable，重写只会产生重复。
- **重放会重新发布事件**：下游（EventStore / 账户 / 分析）会收到重复事件，
  必须依靠 seq/哈希链幂等消费来避免重复副作用。
- 重放遇到第一条无法解码或无法路由的记录会立即失败（绝不静默跳过）。
- `RestoreFromSnapshot` 只有在每个恢复的订单簿都处理完各自的重放命令后才返回。

### 重放辅助 API 的语义约定

- `ReadLogs(marketID, lastProcessedSeq, handler)`：**从 `lastProcessedSeq` 之后读取**，
  即读取 `seq > lastProcessedSeq` 的记录（不包含 `lastProcessedSeq` 本身）。
- `ReadRange(marketID, start, end)`：读取 `[start, end]` 闭区间。
- `LastOffset(marketID)`：返回该市场 WAL keyspace 中的**最大 SeqID**，
  不是文件字节偏移（命名沿用 offset 习惯，语义是序号）。

## Crash 注入恢复测试

`matching/crash_recovery_test.go` 在随机化之前先回答了一个更根本的问题：恢复正确性取决于
**crash 点与快照的相对位置、事件形态覆盖、重复 replay 的幂等**，与订单数量无关。因此
harness 用一条覆盖全部事件形态的固定脚本（11 条命令 → 14 条事件：挂单 / 部分成交 /
IOC 剩余拒单 / 撤单 / 改单重挂 / maker 价成交 / 市价按预算），在多个 crash/快照组合下运行，
并与无 crash 的 reference 运行对比最终状态：

- **对比面**：订单簿深度（按值渲染）、`lastCmdSeqID`、事件日志逐行内容、事件哈希链头；
- **场景矩阵**：空快照+中途 crash（全量 replay）、快照+尾部 replay、crash 紧挨快照
  （尾部为空）、中段快照+crash；
- **幂等验证**：每个场景收尾再纯恢复一次——事件不重复（唯一键去重）、链头原地不变、
  `MismatchCount` 为 0。

实现手段：命令逐条下发 + 屏障查询（`GetStats` 与命令共享环形缓冲区，查询返回即此前命令
全部 durable 且撮合完毕），crash 在命令边界模拟。

**覆盖范围的边界**：测试覆盖的是命令边界上的可恢复状态。进程内无法真杀进程，但
`AppendBatch` 先于撮合提交，命令边界上的停止与崩溃在数据面上等价。真实进程崩溃还可能
发生在 WAL durable 之后、事件异步落 SQLite 之前——这一段的兜底不在测试矩阵内，而是
由恢复机制本身保证：WAL replay 会重新发布事件，`EventStore` 的唯一键
（`UNIQUE(symbol, seq_id)`）与哈希链兜住重叠区与内容漂移。真实崩溃额外丢失的只是尚未
提交 WAL 的命令，那部分由客户端幂等重试兜底（见 README「提交语义」）。

## 持久化契约（完整版）

- 一条命令只有在 WAL `AppendBatch` 返回 nil（即组提交——`db.Write` +
  `FlushWAL(true)`——已完成）后才被视为已提交。
- 撮合引擎绝不在 WAL 提交前修改内存中的订单簿状态：`executeCommand` 严格在包含该命令的
  批次 durable 之后运行。
- 如果 `AppendBatch` 返回错误或超时，市场会被暂停，受影响的命令被丢弃且**不保证产生
  拒单事件**。
- 进程崩溃重启后，所有已提交命令恰好生效一次（恢复流程见上文）。注意这要求宿主在启动时
  调用 `RestoreFromSnapshot`——演示用的 `main.go` 还没有接线。
- 重放产生的事件可以被安全地重复发布：下游 `EventStore` 按 `(symbol, seq_id)` 唯一键
  幂等消费，并用事件哈希链校验内容与原始运行一致；链头不一致或 seq 不连续都会让恢复
  直接失败，而不是带着错误状态上线。
- 崩溃前已入队但尚未 WAL 提交的命令可能丢失，必须由客户端以幂等订单 ID 重试。
  公开 API（`PlaceOrder`/`AmendOrder`/`CancelOrder`）在入队后即返回，而不是在提交后返回。

## 已知缺口

- `WALEngine.Close()` 不是幂等的（调用两次会 panic）；引擎关闭不会自动 flush/close
  WAL——调用方必须显式执行（`main.go` 展示了预期顺序：`engine.Shutdown` →
  `walEngine.Close()`）。
- CreateMarket 不写 WAL：上次快照之后新建的市场崩溃后无法恢复（见 README「当前限制」）。
