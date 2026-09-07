# 项目结构（文件级）

本文是 README「项目结构」一节的展开版：逐个文件说明职责。占位/桩文件不在这里展开，
统一列在 README 的「当前限制」中。

## 顶层

```text
orderbook-wal-lab/
├── main.go                      # 演示入口（非生产启动器）：引擎 + WAL 接线、创建市场、
│                                #   Relay 扇出（EventStore + 账户流 + 分析流）、优雅关闭
├── go.mod / go.sum
└── common/
    ├── models.go                # Order 结构体（侵入式链表指针、冰山字段）、InputEvent、
    │                            #   DepthChange、版本常量
    ├── error.go                 # 哨兵错误：ErrWALShutdown、ErrWALTimeout、ErrShutdown 等
    └── logger.go                # 全局 slog JSON 日志器
```

## matching/（撮合引擎）

```text
matching/
├── engine.go                # MatchingEngine：市场注册表（sync.Map）、命令路由、
│                            #   PlaceOrder/AmendOrder/CancelOrder API、快照/恢复、Shutdown
├── disruptor.go             # 通用无锁 MPSC RingBuffer[T]：CAS Claim/Commit、
│                            #   published[] 槽位可见性、单消费者循环、优雅排空
├── orderbook.go             # OrderBook actor：买/卖两侧队列、状态机、簿内 SeqID、
│                            #   WAL 攒批、撮合处理器、冰山补单、快照
├── queue.go                 # 订单簿的一侧：跳表索引的价格档位，
│                            #   每个价格一条 FIFO 双向订单链表
├── helper.go                # 从日志投影深度变化
├── snapshot.go              # 快照文件格式：分段、footer 布局、CRC32、代际轮转
├── protocol/
│   ├── command.go           # 命令信封（MarketID/SeqID/Type/Payload）、命令类型
│   ├── types.go             # Side、OrderType、LogType、RejectReason、深度/统计响应
│   └── serializer.go        # Serializer 接口，基于 sonic 的 JSON 实现
├── structure/
│   ├── pooled_skiplist.go   # 池化跳表（订单簿使用的价格索引，数组式 arena 管理）
│   └── llrb_tree.go         # 数组式 LLRB 树（基准测试对照，未接入）
└── *_test.go                # 订单簿 / 冰山单 / 引擎的测试与基准、crash 注入恢复测试
```

## orderlog/（事件定义与扇出）

```text
orderlog/
├── log.go                   # PublishLog 接口、OrderBookLog 事件（open/match/cancel/...）、
│                            #   对象池、事件构造函数
├── relay.go                 # Relay：实现 PublishLog 的扇出管道——
│                            #   事件先落库（journal/EventStore），再逐 Sink 投递下游
├── memory.go                # MemoryPublishLog 落地端（测试用）
└── discard.go               # DiscardPublishLog 落地端（基准测试用）
```

## persistence/（WAL 与事件日志）

```text
persistence/
├── wal.go                   # WALEngine（RocksDB）：AppendBatch 唯一写入口 +
│                            #   groupCommitter（攒批/组提交协程）、重放辅助方法
└── event_store.go           # EventStore（SQLite）：实现 PublishLog，
                             #   把撮合事件追加进 order_book_events 事件日志
```

## accounts/（复式记账账户与清结算）

```text
accounts/
├── store.go                   # 账本 SQLite schema：ledger_entries 复式流水、
│                              #   account_balances 余额投影、consumer_offsets 消费位点、
│                              #   recon_reports 对账结果
├── event.go                   # Event：账户域输入契约（集成事件）+
│                              #   订单簿事件 → 账户事件的翻译函数
├── stream.go                  # Stream：进程内事件流（channel 模拟 MQ，
│                              #   单生产者单消费者，FIFO）
├── stream_sink.go             # StreamSink：orderlog.Sink 实现——
│                              #   把订单簿事件翻译成账户事件后投递进 Stream
├── ledger.go                  # Ledger：账户事件消费者（Confirm/Cancel），
│                              #   seq 缺口 + 哈希链 fail-stop，Freeze（Try），Deposit
├── gateway.go                 # Gateway：下单前的资金闸门，预冻结后转发引擎
├── recon.go                   # 三层对账：journal 平衡 / 投影一致 / 偿付能力
└── ledger_test.go             # 结算、幂等重放、断链停机、对账、引擎端到端测试
```

## analytics/（分析投影与归因 Agent）

```text
analytics/
├── event.go                   # Event：分析域输入契约（保留全量字段）+ 订单簿事件翻译
├── stream.go                  # Stream：进程内事件流（channel 模拟 MQ，与账户侧同构）
├── sink.go                    # StreamSink：orderlog.Sink 实现，事件翻译后投递进分析流
├── store/
│   ├── schema.go              # analytics.db 全部表结构（影子表 + Agent 留痕表）
│   ├── aggregator.go          # Aggregator：消费事件流，幂等/缺口/哈希链 fail-stop，
│   │                          #   写分钟桶统计与盘口快照（同事务）
│   ├── shadowbook.go          # 内存影子订单簿：产出 spread / 深度带快照指标
│   └── store.go               # 只读连接 OpenDB；断链后清影子表全量重放的 Reset
├── tools/
│   ├── catalog.go             # 工具目录注册表（白名单）与参数解析助手
│   └── tools.go               # 六个确定性只读 SQL 工具（环比/归因/下钻/画像/基线/盘口质量）
├── agent/
│   ├── agent.go               # Ask 主链路：规划 → 降级 → 执行 → 结论 → grounding → 留痕
│   ├── plan.go                # PlanStep（DAG）、确定性 Validate、LLM 规划 + repair、降级模板
│   ├── execute.go             # Kahn 拓扑分层执行，{{Sx.field}} 引用解析，逐步留痕
│   ├── grounding.go           # 结论数字对查询结果的可追溯校验与 ⚠️ 警告段
│   ├── llm.go                 # ChatClient 抽象、OpenAI 兼容客户端、脚本化 MockClient
│   └── trace.go               # analysis_run / step_run 落库留痕
├── evals/
│   ├── golden.go              # GoldenCase 全链路断言 runner（发版门禁，离线确定）
│   ├── golden_cases.go        # 种子数据与五个黄金用例
│   └── feedback.go            # 评分反馈记录、bad case 列表与归因聚类
└── *_test.go                  # 投影/工具/规划/执行/grounding/golden/feedback 各层测试
```

## 依赖方向

```text
main → matching → orderlog → common/protocol
              ↘ persistence ↗
accounts  → orderlog（PublishLog/Sink）、common、matching/protocol（类型）
analytics → orderlog（PublishLog/Sink）、common、matching/protocol（类型）
```
