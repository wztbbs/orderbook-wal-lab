package accounts

// 端到端订单流测试：真实撮合引擎 + 真实账本全链路
// （Gateway.Freeze → Engine.PlaceOrder → 撮合 → teePublishLog → Relay → Stream → Ledger.Run），
// 按订单类型组织用例矩阵，每个用例断言三个面：事件流（MemoryPublishLog 留档）、
// 订单簿状态（Depth/GetStats）、账户余额（Ledger.GetBalance）。
// 与 ledger_test.go 互补：那里用手搓事件直接驱动 Ledger 做单元级断言，
// 这里不伪造任何事件，全部来自引擎真实撮合输出。
//
// 数据落点与生产同构：账户写 data/ledger_test.db，订单簿事件经 Relay 的 journal
// 写 data/order_book_test.db（生产对应 data/ledger.db、data/order_book.db）。
// 每个用例开始时重置测试库（resetTestDB），结束后不清理，可用 sqlite3 手动观察。

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
)

const e2eMarket = "BTC-USDT"

// teePublishLog 把引擎发布的事件同时送给 MemoryPublishLog（拷贝留档供断言）
// 和 Relay（翻译投递驱动账户结算）。两个下游都同步处理完即返回、不持有
// 事件引用（memory 拷贝、relay 翻译成 Event 值），满足 PublishLog 的池化契约。
type teePublishLog struct {
	a, b orderlog.PublishLog
}

func (t *teePublishLog) Publish(logs []*orderlog.OrderBookLog) {
	t.a.Publish(logs) // memory：拷贝留档
	t.b.Publish(logs) // relay：驱动账户
}

// e2eEnv 一套独立的全链路环境；每个 subtest 各建一套，避免订单残留互相干扰。
type e2eEnv struct {
	ledger *Ledger
	gw     *Gateway
	engine *matching.MatchingEngine
	mem    *orderlog.MemoryPublishLog
}

func newE2EEnv(t *testing.T) *e2eEnv {
	t.Helper()
	ledger := newTestLedger(t)
	mem := orderlog.NewMemoryPublishLog()
	stream := NewStream(1024)
	// 与生产 main.go 同构：Relay 的 journal 接真实 EventStore（测试库
	// data/order_book_test.db），订单簿事件落库后可用 sqlite3 观察；
	// mem 只是断言用的观察者，不再是事件的落点。
	engine := matching.NewMatchingEngine(&teePublishLog{a: mem, b: orderlog.NewRelay(newTestEventStore(t), NewStreamSink(stream))})
	go ledger.Run(stream)
	// 关机顺序与 main.go 一致：先停引擎（不再产出事件），再关流（Ledger 排尽尾部）。
	// EventStore.Close / ledger.Close 由各自 helper 先注册，LIFO 下排在其后执行
	// （EventStore.Close 会排尽写盘队列，保证事件全部落库）。
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = engine.Shutdown(ctx)
		stream.Close()
	})

	_, err := engine.AddOrderBook("admin", e2eMarket)
	require.NoError(t, err)
	return &e2eEnv{ledger: ledger, gw: NewGateway(engine, ledger), engine: engine, mem: mem}
}

func (e *e2eEnv) place(t *testing.T, cmd *protocol.PlaceOrderCommand) {
	t.Helper()
	if cmd.Timestamp == 0 {
		cmd.Timestamp = testTS
	}
	require.NoError(t, e.gw.PlaceOrder(context.Background(), e2eMarket, cmd))
}

// waitLogs 等事件留档达到 n 条后返回快照。撮合产出事件是异步的，
// 必须先等齐再做序列断言。
func (e *e2eEnv) waitLogs(t *testing.T, n int) []*orderlog.OrderBookLog {
	t.Helper()
	require.Eventually(t, func() bool { return e.mem.Count() >= n },
		2*time.Second, 10*time.Millisecond, "expected >= %d logs, got %d", n, e.mem.Count())
	return e.mem.Logs()
}

// waitBalance 等账户投影追平到期望值（账户消费走 stream，异步）。
func (e *e2eEnv) waitBalance(t *testing.T, userID uint64, asset, wantAvail, wantFrozen string) {
	t.Helper()
	require.Eventually(t, func() bool {
		avail, frozen, err := e.ledger.GetBalance(userID, asset)
		return err == nil && avail.String() == wantAvail && frozen.String() == wantFrozen
	}, 2*time.Second, 10*time.Millisecond, "balance %d/%s never reached (%s, %s)", userID, asset, wantAvail, wantFrozen)
}

// depth 同步查询订单簿深度。查询与命令走同一 ring buffer 且按序应答，
// 返回即意味着此前所有命令已撮合完（barrier 语义）。
func (e *e2eEnv) depth(t *testing.T) *protocol.GetDepthResponse {
	t.Helper()
	d, err := e.engine.OrderBook(e2eMarket).Depth(10)
	require.NoError(t, err)
	return d
}

func (e *e2eEnv) stats(t *testing.T) *protocol.GetStatsResponse {
	t.Helper()
	s, err := e.engine.OrderBook(e2eMarket).GetStats()
	require.NoError(t, err)
	return s
}

func TestE2EOrderFlow(t *testing.T) {
	// 惯例：user 1 = 买方（USDT），user 2 = 卖方（BTC）。

	t.Run("Limit 全额成交", func(t *testing.T) {
		env := newE2EEnv(t)
		require.NoError(t, env.ledger.Deposit(1, "USDT", dec(500000), testTS))
		require.NoError(t, env.ledger.Deposit(2, "BTC", dec(10), testTS))

		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "s1", Side: common.Sell, OrderType: common.Limit, Price: "50000", Size: "5", UserID: 2,
		})
		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "b1", Side: common.Buy, OrderType: common.Limit, Price: "50000", Size: "5", UserID: 1,
		})

		// 事件流：卖方挂单 open + 一笔全额 match（taker=b1，maker=s1）
		logs := env.waitLogs(t, 2)
		require.Equal(t, protocol.LogTypeOpen, logs[0].Type)
		assert.Equal(t, "s1", logs[0].OrderID)
		m := logs[1]
		require.Equal(t, protocol.LogTypeMatch, m.Type)
		assert.Equal(t, "b1", m.OrderID)
		assert.Equal(t, uint64(1), m.UserID)
		assert.Equal(t, common.Buy, m.Side)
		assert.Equal(t, "s1", m.MakerOrderID)
		assert.Equal(t, uint64(2), m.MakerUserID)
		assert.Equal(t, "50000", m.Price.String())
		assert.Equal(t, "5", m.Size.String())

		// 订单簿：两档清空
		d := env.depth(t)
		assert.Empty(t, d.Asks)
		assert.Empty(t, d.Bids)

		// 账户：买方付 250000 USDT 得 5 BTC，卖方反之，双方冻结清零
		env.waitBalance(t, 1, "USDT", "250000", "0")
		env.waitBalance(t, 1, "BTC", "5", "0")
		env.waitBalance(t, 2, "USDT", "250000", "0")
		env.waitBalance(t, 2, "BTC", "5", "0")
		require.False(t, env.ledger.Halted(), "ledger halted: %v", env.ledger.HaltError())
	})

	t.Run("Limit 部分成交挂残余", func(t *testing.T) {
		env := newE2EEnv(t)
		require.NoError(t, env.ledger.Deposit(1, "USDT", dec(500000), testTS))
		require.NoError(t, env.ledger.Deposit(2, "BTC", dec(10), testTS))

		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "s1", Side: common.Sell, OrderType: common.Limit, Price: "50000", Size: "10", UserID: 2,
		})
		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "b1", Side: common.Buy, OrderType: common.Limit, Price: "50000", Size: "4", UserID: 1,
		})

		// 事件流：open(s1) + match(4)。taker 全额成交无残余 open；
		// maker 残余 6 留在簿上，不产生新事件。
		logs := env.waitLogs(t, 2)
		require.Equal(t, protocol.LogTypeOpen, logs[0].Type)
		m := logs[1]
		require.Equal(t, protocol.LogTypeMatch, m.Type)
		assert.Equal(t, "b1", m.OrderID)
		assert.Equal(t, "s1", m.MakerOrderID)
		assert.Equal(t, "50000", m.Price.String())
		assert.Equal(t, "4", m.Size.String())
		assert.Equal(t, 2, env.mem.Count(), "fully-filled taker must not rest")

		// 订单簿：卖一剩 6
		d := env.depth(t)
		require.Len(t, d.Asks, 1)
		assert.Equal(t, "50000", d.Asks[0].Price)
		assert.Equal(t, "6", d.Asks[0].Size)
		assert.Empty(t, d.Bids)
		assert.Equal(t, int64(1), env.stats(t).AskOrderCount)

		// 账户：买方 200000 冻结全部结清（无残余挂单）；卖方 BTC 冻结=残余 6
		env.waitBalance(t, 1, "USDT", "300000", "0")
		env.waitBalance(t, 1, "BTC", "4", "0")
		env.waitBalance(t, 2, "USDT", "200000", "0")
		env.waitBalance(t, 2, "BTC", "0", "6")
		require.False(t, env.ledger.Halted(), "ledger halted: %v", env.ledger.HaltError())
	})

	t.Run("Limit 价格改进", func(t *testing.T) {
		env := newE2EEnv(t)
		require.NoError(t, env.ledger.Deposit(1, "USDT", dec(1000000), testTS))
		require.NoError(t, env.ledger.Deposit(2, "BTC", dec(10), testTS))

		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "s1", Side: common.Sell, OrderType: common.Limit, Price: "50000", Size: "5", UserID: 2,
		})
		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "b1", Side: common.Buy, OrderType: common.Limit, Price: "50100", Size: "5", UserID: 1,
		})

		// 事件流：成交价取 maker 价 50000，而非 taker 限价 50100
		logs := env.waitLogs(t, 2)
		m := logs[1]
		require.Equal(t, protocol.LogTypeMatch, m.Type)
		assert.Equal(t, "50000", m.Price.String())
		assert.Equal(t, "5", m.Size.String())

		d := env.depth(t)
		assert.Empty(t, d.Asks)
		assert.Empty(t, d.Bids)

		// 账户：买方按 50100 冻结 250500，按 50000 实扣 250000，
		// 价差 500 立即返还 available
		env.waitBalance(t, 1, "USDT", "750000", "0")
		env.waitBalance(t, 1, "BTC", "5", "0")
		env.waitBalance(t, 2, "USDT", "250000", "0")
		env.waitBalance(t, 2, "BTC", "5", "0")
		require.False(t, env.ledger.Halted(), "ledger halted: %v", env.ledger.HaltError())
	})

	t.Run("Market 买扫多档", func(t *testing.T) {
		env := newE2EEnv(t)
		require.NoError(t, env.ledger.Deposit(1, "USDT", dec(1000000), testTS))
		require.NoError(t, env.ledger.Deposit(2, "BTC", dec(10), testTS))

		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "s1", Side: common.Sell, OrderType: common.Limit, Price: "50000", Size: "3", UserID: 2,
		})
		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "s2", Side: common.Sell, OrderType: common.Limit, Price: "50100", Size: "2", UserID: 2,
		})
		// 市价买：预算 300000（QuoteSize），实际吃掉 3*50000 + 2*50100 = 250200
		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "m1", Side: common.Buy, OrderType: common.Market, Price: "0", Size: "0",
			QuoteSize: "300000", UserID: 1,
		})

		// 事件流：两笔 open + 两笔 match（逐档）+ 预算余量 no_liquidity reject
		logs := env.waitLogs(t, 5)
		require.Equal(t, protocol.LogTypeOpen, logs[0].Type)
		require.Equal(t, protocol.LogTypeOpen, logs[1].Type)
		m1, m2 := logs[2], logs[3]
		require.Equal(t, protocol.LogTypeMatch, m1.Type)
		assert.Equal(t, "m1", m1.OrderID)
		assert.Equal(t, "s1", m1.MakerOrderID)
		assert.Equal(t, "50000", m1.Price.String())
		assert.Equal(t, "3", m1.Size.String())
		require.Equal(t, protocol.LogTypeMatch, m2.Type)
		assert.Equal(t, "s2", m2.MakerOrderID)
		assert.Equal(t, "50100", m2.Price.String())
		assert.Equal(t, "2", m2.Size.String())
		rj := logs[4]
		require.Equal(t, protocol.LogTypeReject, rj.Type)
		assert.Equal(t, "m1", rj.OrderID)
		assert.Equal(t, protocol.RejectReasonNoLiquidity, rj.RejectReason)

		// 订单簿：两档全被吃掉
		d := env.depth(t)
		assert.Empty(t, d.Asks)
		assert.Empty(t, d.Bids)

		// 账户：按实际成交扣款 250200，预算余量 49800 由 reject 解冻
		env.waitBalance(t, 1, "USDT", "749800", "0")
		env.waitBalance(t, 1, "BTC", "5", "0")
		env.waitBalance(t, 2, "USDT", "250200", "0")
		env.waitBalance(t, 2, "BTC", "5", "0")
		require.False(t, env.ledger.Halted(), "ledger halted: %v", env.ledger.HaltError())
	})

	t.Run("Market 无流动性", func(t *testing.T) {
		env := newE2EEnv(t)
		require.NoError(t, env.ledger.Deposit(1, "USDT", dec(1000000), testTS))

		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "m1", Side: common.Buy, OrderType: common.Market, Price: "0", Size: "0",
			QuoteSize: "100000", UserID: 1,
		})

		// 事件流：空簿直接 no_liquidity reject
		logs := env.waitLogs(t, 1)
		require.Equal(t, protocol.LogTypeReject, logs[0].Type)
		assert.Equal(t, "m1", logs[0].OrderID)
		assert.Equal(t, protocol.RejectReasonNoLiquidity, logs[0].RejectReason)

		// 订单簿：不变（空）
		d := env.depth(t)
		assert.Empty(t, d.Asks)
		assert.Empty(t, d.Bids)

		// 账户：冻结全额解冻，余额回到初始
		env.waitBalance(t, 1, "USDT", "1000000", "0")
		require.False(t, env.ledger.Halted(), "ledger halted: %v", env.ledger.HaltError())
	})

	t.Run("IOC 部分成交余量拒单", func(t *testing.T) {
		env := newE2EEnv(t)
		require.NoError(t, env.ledger.Deposit(1, "USDT", dec(1000000), testTS))
		require.NoError(t, env.ledger.Deposit(2, "BTC", dec(10), testTS))

		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "s1", Side: common.Sell, OrderType: common.Limit, Price: "50000", Size: "10", UserID: 2,
		})
		// IOC 买 12 @ 50100：成交 10，余量 2 不挂簿
		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "i1", Side: common.Buy, OrderType: common.IOC, Price: "50100", Size: "12", UserID: 1,
		})

		// 事件流：open(s1) + match(10 @ 50000) + 余量 no_liquidity reject(size=2)
		logs := env.waitLogs(t, 3)
		require.Equal(t, protocol.LogTypeOpen, logs[0].Type)
		m := logs[1]
		require.Equal(t, protocol.LogTypeMatch, m.Type)
		assert.Equal(t, "i1", m.OrderID)
		assert.Equal(t, "s1", m.MakerOrderID)
		assert.Equal(t, "50000", m.Price.String())
		assert.Equal(t, "10", m.Size.String())
		rj := logs[2]
		require.Equal(t, protocol.LogTypeReject, rj.Type)
		assert.Equal(t, "i1", rj.OrderID)
		assert.Equal(t, protocol.RejectReasonNoLiquidity, rj.RejectReason)
		assert.Equal(t, "2", rj.Size.String(), "reject carries the unfilled remainder")

		// 订单簿：IOC 不留残余，簿空
		d := env.depth(t)
		assert.Empty(t, d.Asks)
		assert.Empty(t, d.Bids)

		// 账户：按 10 @ 50000 结算（含 100/张价格改进返还），
		// 余量 2*50100=100200 由 reject 解冻。买方冻结 12*50100=601200，
		// 净支出 500000（avail = 1000000-601200 + 1000 返还 + 100200 解冻）。
		env.waitBalance(t, 1, "USDT", "500000", "0")
		env.waitBalance(t, 1, "BTC", "10", "0")
		env.waitBalance(t, 2, "USDT", "500000", "0")
		env.waitBalance(t, 2, "BTC", "0", "0")
		require.False(t, env.ledger.Halted(), "ledger halted: %v", env.ledger.HaltError())
	})

	t.Run("FOK 数量不足", func(t *testing.T) {
		env := newE2EEnv(t)
		require.NoError(t, env.ledger.Deposit(1, "USDT", dec(1000000), testTS))
		require.NoError(t, env.ledger.Deposit(2, "BTC", dec(10), testTS))

		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "s1", Side: common.Sell, OrderType: common.Limit, Price: "50000", Size: "3", UserID: 2,
		})
		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "f1", Side: common.Buy, OrderType: common.FOK, Price: "50000", Size: "5", UserID: 1,
		})

		// 事件流：open(s1) + insufficient_size reject，无任何 match
		logs := env.waitLogs(t, 2)
		require.Equal(t, protocol.LogTypeOpen, logs[0].Type)
		rj := logs[1]
		require.Equal(t, protocol.LogTypeReject, rj.Type)
		assert.Equal(t, "f1", rj.OrderID)
		assert.Equal(t, protocol.RejectReasonInsufficientSize, rj.RejectReason)

		// 订单簿：FOK 全有或全无，簿不变
		d := env.depth(t)
		require.Len(t, d.Asks, 1)
		assert.Equal(t, "50000", d.Asks[0].Price)
		assert.Equal(t, "3", d.Asks[0].Size)
		assert.Empty(t, d.Bids)

		// 账户：买方 250000 冻结全额解冻；卖方 3 BTC 仍冻结（挂单还在）
		env.waitBalance(t, 1, "USDT", "1000000", "0")
		env.waitBalance(t, 2, "BTC", "7", "3")
		require.False(t, env.ledger.Halted(), "ledger halted: %v", env.ledger.HaltError())
	})

	t.Run("PostOnly 会成交则拒", func(t *testing.T) {
		env := newE2EEnv(t)
		require.NoError(t, env.ledger.Deposit(1, "USDT", dec(1000000), testTS))
		require.NoError(t, env.ledger.Deposit(2, "BTC", dec(10), testTS))

		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "s1", Side: common.Sell, OrderType: common.Limit, Price: "50000", Size: "5", UserID: 2,
		})
		env.place(t, &protocol.PlaceOrderCommand{
			OrderID: "p1", Side: common.Buy, OrderType: common.PostOnly, Price: "50000", Size: "1", UserID: 1,
		})

		// 事件流：open(s1) + post_only_match reject
		logs := env.waitLogs(t, 2)
		require.Equal(t, protocol.LogTypeOpen, logs[0].Type)
		rj := logs[1]
		require.Equal(t, protocol.LogTypeReject, rj.Type)
		assert.Equal(t, "p1", rj.OrderID)
		assert.Equal(t, protocol.RejectReasonPostOnlyMatch, rj.RejectReason)

		// 订单簿：不变，PostOnly 未挂入
		d := env.depth(t)
		require.Len(t, d.Asks, 1)
		assert.Equal(t, "5", d.Asks[0].Size)
		assert.Empty(t, d.Bids)

		// 账户：买方 50000 冻结全额解冻；卖方 5 BTC 仍冻结
		env.waitBalance(t, 1, "USDT", "1000000", "0")
		env.waitBalance(t, 2, "BTC", "5", "5")
		require.False(t, env.ledger.Halted(), "ledger halted: %v", env.ledger.HaltError())
	})
}
