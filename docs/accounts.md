# 账户与清结算详细设计

`accounts/` 是订单流之外的第二条业务线：**钱的正确性**。撮合的正确性是"状态可重建"，
账户的正确性是"每一分钱有来有去"。

**模块边界**：账户模块负责余额、冻结与复式流水；清结算指根据成交/撤单/拒单事件，
把冻结资金转为成交划转或释放。整体按 TCC 语义组织，但跑在有序事件流上。

本文是 README「账户与清结算」一节的展开版。

## TCC 三态

```text
Try:     下单网关（Gateway.PlaceOrder）在命令进引擎之前预冻结资金
         买单冻结 quote（price*size），卖单冻结 base（size），市价买按 quote_size 冻结预算
Confirm: 撮合产生的成交事件驱动结算——买方冻结按订单价释放，
         成交价的金额转给卖方，价格改善部分立即退回可用
Cancel:  撤单 / 拒单事件释放订单的剩余冻结（由流水聚合推导，不需要冻结单据表）
```

**价格改善的例子**：买单按 100 冻结，实际以 maker 价 98 成交，则 98 支付给卖方，
差额 2 从 frozen 子账户退回 available 子账户。

**为什么撮合核心不动**：冻结在引擎之外的网关层做，结算由事件流驱动；replay 走
`ReplayCommand` 重建订单簿时会重新发布事件，账户侧靠幂等消费兜住重复事件，
不产生重复结算。这正是"命令进 WAL、事件进流水"的边界。

## 事件怎么到达账户

撮合引擎的事件落地端是 `Relay`（`orderlog/relay.go`，实现 `PublishLog`），它把每批事件
先交给 `EventStore` 落库（事实源），再逐下游接收器（Sink）扇出；账户侧的 `StreamSink`
（`accounts/stream_sink.go`）把事件翻译成账户域的 `Event`（集成事件，账户侧不依赖撮合
内部结构），投进进程内事件流 `Stream`（channel 模拟 MQ，单生产者单消费者 FIFO）；
`Ledger.Run` 在独立协程上消费。序号与哈希链（`SeqID`/`PrevHash`/`Hash`）随事件原样继承，
账户端的幂等、缺口与断链校验不受影响。

```text
撮合引擎 ──PublishLog──► Relay ──► EventStore（order_book_events，落库）
                          ├──► Stream（账户事件流）──► Ledger（结算/解冻）
                          └──► Stream（分析事件流）──► Aggregator（统计/快照）
```

## 表设计

| 表 | 角色 |
|---|---|
| `ledger_entries` | 复式记账流水（**账户事实源**）：每条分录含 journal_id、user/asset/子账户、带符号金额、biz_type、关联订单号、事件 seq；冻结就是 `available → frozen` 子账户间转账 |
| `account_balances` | 余额投影（查询用，可从流水重算），含 `available` / `frozen` |
| `consumer_offsets` | 事件消费位点（每市场 last_seq + last_hash）：幂等去重、缺口检测、哈希链锚点三合一 |
| `recon_reports` | 对账结果 |

账户域的真相分层：`ledger_entries` 是唯一真相；`account_balances` 是由流水派生的投影，
不由订单簿事件表（`order_book_events`）充当余额真相。

## 消费纪律与 fail-stop

`consumer_offsets` 按市场维护 `last_seq + last_hash`：

- **幂等去重**：seq ≤ last_seq 的事件跳过（replay 重发安全）；
- **缺口检测**：seq 不连续即失败即停（fail-stop）；
- **哈希链校验**：PrevHash 接不上即失败即停。

**fail-stop 是全局粒度**：Ledger 的 halted 是整个实例的状态——任一市场发现缺口或断链，
**整个 Ledger 停止消费所有市场**，不做单市场隔离。halt 状态不持久化，
重启进程即运维介入路径（重启后从 `consumer_offsets` 继续）。

## 对账（Reconcile）三层检查

1. **journal 平衡**：每个 journal 按资产求和必须为 0——钱不生不灭；
2. **投影一致**：`account_balances` 必须等于 `ledger_entries` 的重算汇总；
3. **偿付能力**：任何账户不允许负余额（系统 faucet 账户除外）。

## 已知取舍

- **冻结泄漏**：引擎侧的暂停/停止类拒单不携带订单条款（Side == 0），账户侧无法立即
  精确解冻，对应冻结会泄漏到对账时由第 2 层检查发现。这是有意取舍 + 当前设计缺口，
  已在 README「当前限制」中列为非生产可接受状态。
- **拒单解冻的判定纪律**：只有 place 路径的拒单（携带订单条款，Side != 0）才会触发
  解冻；amend/cancel 拒单与重复 ID 拒单不携带条款，绝不能动一个可能仍存活订单的冻结。
