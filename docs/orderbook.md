# 订单簿核心结构

本文是订单簿技术细节的展开版（数据结构 + 撮合逻辑）。上游来源与许可证说明见
README「许可证与上游来源」；处理流程、屏障语义与提交语义见 README「订单簿处理流程」。

## 数据结构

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
  时间优先的队首；订单节点的 `Next/Prev` 是侵入式指针，配合 `sync.Pool`，热路径不为
  链表节点分配内存。
- **撮合方向**：撮合循环反复"查看对手方队列的 `Min()` 价位 → 弹出该价位队首订单"，
  这正是跳表 + 双向链表组合要优化的两个操作。
- **衍生读法**：`depth()` = 迭代跳表 + `priceList` 查档位汇总；FOK 流动性预扫描 =
  `priceIterator` 顺跳表逐档累加；快照 = 迭代跳表 + 遍历每档链表。

### 池化跳表（pooled skiplist）

价格索引使用 `matching/structure/pooled_skiplist.go` 的池化跳表：

- 所有节点预分配在一个大切片里，`Forward` 数组存的是**节点下标（int32）而非指针**——
  用下标代替指针换来热路径零堆分配、缓存友好与 GC 压力小；
- 每个节点的 `Forward` 固定开满 `SkiplistMaxLevel = 16` 层（固定大小才能池化复用），
  `Level` 记录实际层高，只有前 `Level` 个槽有效；
- 这里的 arena 指项目内部实现的数组式对象池，**不是 Go runtime 的 experimental arena**；
- 跳表本身不加锁——它只被订单簿的单消费者协程访问。

`matching/structure/llrb_tree.go` 是同思路的 LLRB 树实现，仅作基准对照，未接入。

## 撮合逻辑

撮合按"一个订单类型一个 handler"组织，分派是两层 switch：

1. **按命令类型**（`executeCommand`）：PlaceOrder / CancelOrder / AmendOrder + 三个管理命令
   （Suspend / Resume / UpdateConfig），负责反序列化、市场状态检查后转给具体处理函数。
2. **按订单类型**（`placeOrder`）：Limit / Market / IOC / FOK / PostOnly 各一个 handler。

五个 handler 共享同一套撮合原语（队列操作、成交日志、冰山补单），结构都是三段式，
差别只在"剩余量政策"：前置检查（FOK 先算总量够不够、PostOnly 先查会不会立即成交）→
撮合循环（顺对手盘最优档往下吃）→ 剩余处理（Limit 挂簿；IOC/Market 剩余作废；
FOK 全成或全不碰；PostOnly 只挂不吃）。冰山单的显隐切换是横切逻辑，挂在 Limit 系路径上。

订单类型细节：

- **限价单（Limit）**：撮合后剩余量挂簿；
- **市价单（Market）**：支持按计价金额买入（quote_size 预算），剩余作废；
- **IOC**：立即成交，剩余作废；
- **FOK**：两阶段——先流动性预扫描算总量，不够则一张不碰；
- **Post-Only**：会立即成交则拒绝，只挂不吃；
- **冰山单（Iceberg）**：主动吃单时是完整数量；挂账时才拆分为可见/隐藏部分；
  补单（visible 部分成交后从 hidden 补充）排到队尾，会失去队列优先级。

## 并发模型

- 生产者是任意协程，通过 CAS 竞争环形槽位（无锁 MPSC）；
- 订单簿的全部状态由每个市场唯一的消费者协程持有，簿内不需要任何锁；
- 每个市场的全序由单消费者保证；跨市场没有全局定序器；
- `Depth`、`GetStats` 和 `TakeSnapshot` 作为查询事件进入同一个环形缓冲区，
  通过响应通道应答，从而获得一致视图（屏障语义）。

## 状态机

`Running` / `Suspended`（下单/改单被拒绝，撤单允许）/ `Halted`（全部拒绝）。
WAL 失败会暂停市场；管理命令 Suspend/Resume/UpdateConfig 与普通订单命令一样
进环形缓冲区、分配 SeqID 并写 WAL，恢复时随重放重建市场状态。
