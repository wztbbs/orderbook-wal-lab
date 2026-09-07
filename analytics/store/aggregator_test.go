package store

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/quagmt/udecimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"orderbook-wal-lab/analytics"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/orderlog"
)

const testTS = int64(1_700_000_000_000_000_000)

func dec(v int64) udecimal.Decimal { return udecimal.MustFromInt64(v, 0) }

// chain assigns PrevHash/Hash the way OrderBook.publish does.
func chain(head uint64, logs ...*orderlog.OrderBookLog) uint64 {
	for _, l := range logs {
		l.PrevHash = head
		l.Hash = orderlog.ChainHash(head, l)
		head = l.Hash
	}
	return head
}

// apply 把订单簿事件翻译成分析事件并同步应用（等价于 relay + stream 投递，
// 测试里绕过 channel 直接驱动 Aggregator）。
func apply(a *Aggregator, logs ...*orderlog.OrderBookLog) {
	evs := make([]analytics.Event, 0, len(logs))
	for _, lg := range logs {
		evs = append(evs, analytics.EventFromLog(lg))
	}
	a.Apply(evs)
}

// 测试专用库路径（go test 的工作目录是包目录）：与生产的 data/analytics.db
// 并列落在工程根的 data/ 下，跑完保留供 sqlite3 人工检查。用例开始时整个
// 文件删掉，避免复用旧文件带来的 seq 幂等假绿。
const testAnalyticsDB = "../../data/analytics_test.db"

func newTestAggregator(t *testing.T) *Aggregator {
	t.Helper()
	dir := filepath.Dir(testAnalyticsDB)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, p := range []string{testAnalyticsDB, testAnalyticsDB + "-journal", testAnalyticsDB + "-wal", testAnalyticsDB + "-shm"} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	a, err := NewAggregator(testAnalyticsDB)
	require.NoError(t, err)
	t.Cleanup(func() { a.Close() })
	return a
}

// msRow 读一行 market_stats，供断言。行不存在时全部返回零值。
func msRow(t *testing.T, a *Aggregator, marketID string, bucket int64) (m marketStats, found bool) {
	t.Helper()
	var vb, vq, tbq, tsq string
	err := a.db.QueryRow(
		`SELECT trade_count, volume_base, volume_quote, taker_buy_quote, taker_sell_quote,
		        open_count, cancel_count, amend_count, reject_count
		 FROM market_stats WHERE market_id = ? AND bucket_start = ?`,
		marketID, bucket,
	).Scan(&m.tradeCount, &vb, &vq, &tbq, &tsq, &m.openCount, &m.cancelCount, &m.amendCount, &m.rejectCount)
	if err != nil {
		return marketStats{}, false
	}
	m.volumeBase, _ = udecimal.Parse(vb)
	m.volumeQuote, _ = udecimal.Parse(vq)
	m.takerBuyQuote, _ = udecimal.Parse(tbq)
	m.takerSellQuote, _ = udecimal.Parse(tsq)
	return m, true
}

// usRow 读一行 user_stats，供断言。行不存在时全部返回零值。
func usRow(t *testing.T, a *Aggregator, userID uint64, marketID string, bucket int64) (u userStats, found bool) {
	t.Helper()
	var cv, tv, mv, stv string
	err := a.db.QueryRow(
		`SELECT placed, cancels, cancel_volume, amends, rejects, taker_fills, maker_fills,
		        taker_volume, maker_volume, self_trade_count, self_trade_volume
		 FROM user_stats WHERE user_id = ? AND market_id = ? AND bucket_start = ?`,
		int64(userID), marketID, bucket,
	).Scan(&u.placed, &u.cancels, &cv, &u.amends, &u.rejects, &u.takerFills, &u.makerFills,
		&tv, &mv, &u.selfTradeCount, &stv)
	if err != nil {
		return userStats{}, false
	}
	u.cancelVolume, _ = udecimal.Parse(cv)
	u.takerVolume, _ = udecimal.Parse(tv)
	u.makerVolume, _ = udecimal.Parse(mv)
	u.selfTradeVolume, _ = udecimal.Parse(stv)
	return u, true
}

// activeCount 数 (桶, 角色) 下的活跃用户数。
func activeCount(t *testing.T, a *Aggregator, marketID string, bucket int64, role string) int {
	t.Helper()
	var n int
	require.NoError(t, a.db.QueryRow(
		`SELECT COUNT(DISTINCT user_id) FROM market_stats_users
		 WHERE market_id = ? AND bucket_start = ? AND role = ?`,
		marketID, bucket, role,
	).Scan(&n))
	return n
}

func snapshotCount(t *testing.T, a *Aggregator, marketID string) int {
	t.Helper()
	var n int
	require.NoError(t, a.db.QueryRow(
		`SELECT COUNT(*) FROM book_snapshots WHERE market_id = ?`, marketID,
	).Scan(&n))
	return n
}

const testBucket = testTS / 1_000_000_000 / 60 * 60

// TestAggregatorOpenMatchCancel 覆盖一条完整的挂单→成交→撤单序列在
// market_stats / user_stats / market_stats_users 上的投影。
func TestAggregatorOpenMatchCancel(t *testing.T) {
	a := newTestAggregator(t)

	open := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	match := orderlog.NewMatchLog(2, 1, "BTC-USDT", "b1", 1, common.Buy, common.Limit, "s1", 2, dec(50000), dec(4), testTS)
	cancel := orderlog.NewCancelLog(3, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(6), common.Limit, testTS)
	chain(0, open, match, cancel)
	apply(a, open, match, cancel)
	require.False(t, a.Halted(), "aggregator halted: %v", a.HaltError())

	// 市场桶：1 挂 1 成 1 撤；成交 4 BTC / 200000 USDT，taker 为主动买
	ms, found := msRow(t, a, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, int64(1), ms.tradeCount)
	assert.Equal(t, "4", ms.volumeBase.String())
	assert.Equal(t, "200000", ms.volumeQuote.String())
	assert.Equal(t, "200000", ms.takerBuyQuote.String())
	assert.Equal(t, "0", ms.takerSellQuote.String())
	assert.Equal(t, int64(1), ms.openCount)
	assert.Equal(t, int64(1), ms.cancelCount)
	assert.Equal(t, int64(0), ms.amendCount)
	assert.Equal(t, int64(0), ms.rejectCount)

	// taker（user 1）：吃单 4
	us1, found := usRow(t, a, 1, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, int64(0), us1.placed)
	assert.Equal(t, int64(1), us1.takerFills)
	assert.Equal(t, "4", us1.takerVolume.String())
	assert.Equal(t, int64(0), us1.makerFills)
	assert.Equal(t, int64(0), us1.selfTradeCount)

	// maker（user 2）：挂单 10、被吃 4、撤余量
	us2, found := usRow(t, a, 2, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, int64(1), us2.placed)
	assert.Equal(t, int64(1), us2.makerFills)
	assert.Equal(t, "4", us2.makerVolume.String())
	assert.Equal(t, int64(1), us2.cancels)
	assert.Equal(t, "6", us2.cancelVolume.String()) // 撤单量 = 撤单时剩余量
	assert.Equal(t, int64(0), us2.takerFills)

	// 活跃事实：挂单方 placer、成交双方 taker/maker
	assert.Equal(t, 1, activeCount(t, a, "BTC-USDT", testBucket, "placer"))
	assert.Equal(t, 1, activeCount(t, a, "BTC-USDT", testBucket, "taker"))
	assert.Equal(t, 1, activeCount(t, a, "BTC-USDT", testBucket, "maker"))

	// 撤单后簿空，批次内成交后又撤空——空簿不落快照
	assert.Equal(t, 0, snapshotCount(t, a, "BTC-USDT"))
}

// TestAggregatorSelfTrade：UserID==MakerUserID 的成交同时计 taker/maker
// 并额外计 self_trade。
func TestAggregatorSelfTrade(t *testing.T) {
	a := newTestAggregator(t)

	open := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 7, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	match := orderlog.NewMatchLog(2, 1, "BTC-USDT", "b1", 7, common.Buy, common.Limit, "s1", 7, dec(50000), dec(3), testTS)
	chain(0, open, match)
	apply(a, open, match)
	require.False(t, a.Halted(), "aggregator halted: %v", a.HaltError())

	us, found := usRow(t, a, 7, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, int64(1), us.takerFills)
	assert.Equal(t, int64(1), us.makerFills)
	assert.Equal(t, "3", us.takerVolume.String())
	assert.Equal(t, "3", us.makerVolume.String())
	assert.Equal(t, int64(1), us.selfTradeCount)
	assert.Equal(t, "3", us.selfTradeVolume.String())
}

// TestAggregatorReplayDedup：同 seq 重放整批跳过，统计恰好计一次。
func TestAggregatorReplayDedup(t *testing.T) {
	a := newTestAggregator(t)

	build := func() (*orderlog.OrderBookLog, *orderlog.OrderBookLog) {
		open := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
		match := orderlog.NewMatchLog(2, 1, "BTC-USDT", "b1", 1, common.Buy, common.Limit, "s1", 2, dec(50000), dec(4), testTS)
		chain(0, open, match)
		return open, match
	}

	o1, m1 := build()
	apply(a, o1, m1)
	o2, m2 := build()
	apply(a, o2, m2) // replay duplicate
	require.False(t, a.Halted())

	ms, found := msRow(t, a, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, int64(1), ms.tradeCount)
	assert.Equal(t, "4", ms.volumeBase.String())
	assert.Equal(t, int64(1), ms.openCount)
}

// TestAggregatorGapHalts：seq 缺口触发 halt，违规批次整体回滚不写脏数据，
// 后续批次直接丢弃。
func TestAggregatorGapHalts(t *testing.T) {
	a := newTestAggregator(t)

	e1 := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	chain(0, e1)
	apply(a, e1)
	require.False(t, a.Halted())

	// seq 3 到达（seq 2 缺失）-> halt；该批撤单不得落账
	e3 := orderlog.NewCancelLog(3, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	chain(2, e3) // chained as if seq 2 existed
	apply(a, e3)
	assert.True(t, a.Halted())
	assert.ErrorContains(t, a.HaltError(), "event gap")

	ms, found := msRow(t, a, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, int64(1), ms.openCount)
	assert.Equal(t, int64(0), ms.cancelCount, "halted batch must not write")

	// halt 后后续批次直接丢弃
	e4 := orderlog.NewCancelLog(4, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	chain(e3.Hash, e4)
	apply(a, e4)
	ms, _ = msRow(t, a, "BTC-USDT", testBucket)
	assert.Equal(t, int64(0), ms.cancelCount)
}

// TestAggregatorChainBreakHalts：PrevHash 接不上即断链 halt。
func TestAggregatorChainBreakHalts(t *testing.T) {
	a := newTestAggregator(t)

	e1 := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	head := chain(0, e1)
	apply(a, e1)
	require.False(t, a.Halted())

	e2 := orderlog.NewCancelLog(2, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	e2.PrevHash = head + 1
	e2.Hash = orderlog.ChainHash(e2.PrevHash, e2)
	apply(a, e2)
	assert.True(t, a.Halted())
	assert.ErrorContains(t, a.HaltError(), "hash chain broken")

	ms, found := msRow(t, a, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, int64(0), ms.cancelCount)
}

// TestAggregatorResetReplay：Reset 清影子表与位点后可全量重放，
// 重放结果与首次一致；trace 表保留。
func TestAggregatorResetReplay(t *testing.T) {
	a := newTestAggregator(t)

	build := func() []*orderlog.OrderBookLog {
		open := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
		match := orderlog.NewMatchLog(2, 1, "BTC-USDT", "b1", 1, common.Buy, common.Limit, "s1", 2, dec(50000), dec(4), testTS)
		chain(0, open, match)
		return []*orderlog.OrderBookLog{open, match}
	}

	apply(a, build()...)
	require.False(t, a.Halted())
	before, _ := msRow(t, a, "BTC-USDT", testBucket)

	// trace 表留一行，验证 Reset 不清 trace
	_, err := a.db.Exec(`INSERT INTO analysis_run (question, status, created_at) VALUES ('q', 'done', 1)`)
	require.NoError(t, err)

	require.NoError(t, a.Reset())

	// 影子表已清空
	_, found := msRow(t, a, "BTC-USDT", testBucket)
	assert.False(t, found, "market_stats must be cleared by Reset")
	assert.Equal(t, 0, activeCount(t, a, "BTC-USDT", testBucket, "taker"))
	// trace 表保留
	var n int
	require.NoError(t, a.db.QueryRow(`SELECT COUNT(*) FROM analysis_run`).Scan(&n))
	assert.Equal(t, 1, n)

	// 全量重放（同样的 seq 从 1 开始，说明位点已归零）
	apply(a, build()...)
	require.False(t, a.Halted(), "replay after Reset must consume from scratch: %v", a.HaltError())
	after, found := msRow(t, a, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, before, after, "replay after Reset must reproduce identical stats")
}

// TestAggregatorHaltThenReset：断链 halt 后 Reset 恢复消费。
func TestAggregatorHaltThenReset(t *testing.T) {
	a := newTestAggregator(t)

	e1 := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	chain(0, e1)
	apply(a, e1)

	e3 := orderlog.NewCancelLog(3, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	chain(2, e3)
	apply(a, e3)
	require.True(t, a.Halted())

	require.NoError(t, a.Reset())
	assert.False(t, a.Halted())
	assert.NoError(t, a.HaltError())

	apply(a, e1) // 重放同一份事件
	require.False(t, a.Halted())
	ms, found := msRow(t, a, "BTC-USDT", testBucket)
	require.True(t, found)
	assert.Equal(t, int64(1), ms.openCount)
}

// TestAggregatorSnapshotThrottle：快照按事件时间节流——同一市场距上次快照
// 不足 1s 的批次不再落行，超过 1s 才落新行。
func TestAggregatorSnapshotThrottle(t *testing.T) {
	a := newTestAggregator(t)

	mkBook := func(seq uint64, ts int64) []*orderlog.OrderBookLog {
		bid := orderlog.NewOpenLog(seq, "BTC-USDT", "b"+udecimal.MustFromInt64(int64(seq), 0).String(), 1, common.Buy, dec(99), dec(1), common.Limit, ts)
		ask := orderlog.NewOpenLog(seq+1, "BTC-USDT", "s"+udecimal.MustFromInt64(int64(seq), 0).String(), 2, common.Sell, dec(101), dec(1), common.Limit, ts)
		return []*orderlog.OrderBookLog{bid, ask}
	}

	b1 := mkBook(1, testTS)
	head := chain(0, b1...)
	apply(a, b1...)
	require.False(t, a.Halted())
	assert.Equal(t, 1, snapshotCount(t, a, "BTC-USDT"))

	// +0.5s：不足节流间隔，不落新快照
	b2 := mkBook(3, testTS+500_000_000)
	head = chain(head, b2...)
	apply(a, b2...)
	require.False(t, a.Halted())
	assert.Equal(t, 1, snapshotCount(t, a, "BTC-USDT"))

	// +2s：超过节流间隔，落第二行
	b3 := mkBook(5, testTS+2_000_000_000)
	chain(head, b3...)
	apply(a, b3...)
	require.False(t, a.Halted())
	assert.Equal(t, 2, snapshotCount(t, a, "BTC-USDT"))
}

// TestAggregatorSnapshotContent：快照行的价差与深度带数值精确落库。
// 盘口：bid 99.95/1 + 99.92/2 + 99.90/3 + 99.5/4 + 98.9/5，
// ask 100.05/3 + 100.08/4 + 100.10/5 + 100.5/6 + 101.5/7。
// mid = 100，spread = 10bps；±10bps 带 [99.9, 100.1]，±100bps 带 [99, 101]（含边界）。
func TestAggregatorSnapshotContent(t *testing.T) {
	a := newTestAggregator(t)

	type lvl struct {
		id    string
		side  common.Side
		price udecimal.Decimal
		size  udecimal.Decimal
	}
	levels := []lvl{
		{"b1", common.Buy, udecimal.MustFromInt64(9995, 2), dec(1)},
		{"b2", common.Buy, udecimal.MustFromInt64(9992, 2), dec(2)},
		{"b3", common.Buy, udecimal.MustFromInt64(999, 1), dec(3)},
		{"b4", common.Buy, udecimal.MustFromInt64(995, 1), dec(4)},
		{"b5", common.Buy, udecimal.MustFromInt64(989, 1), dec(5)},
		{"s1", common.Sell, udecimal.MustFromInt64(10005, 2), dec(3)},
		{"s2", common.Sell, udecimal.MustFromInt64(10008, 2), dec(4)},
		{"s3", common.Sell, udecimal.MustFromInt64(1001, 1), dec(5)},
		{"s4", common.Sell, udecimal.MustFromInt64(1005, 1), dec(6)},
		{"s5", common.Sell, udecimal.MustFromInt64(1015, 1), dec(7)},
	}
	logs := make([]*orderlog.OrderBookLog, 0, len(levels))
	for i, lv := range levels {
		user := uint64(1)
		if lv.side == common.Sell {
			user = 2
		}
		logs = append(logs, orderlog.NewOpenLog(uint64(i+1), "BTC-USDT", lv.id, user, lv.side, lv.price, lv.size, common.Limit, testTS))
	}
	chain(0, logs...)
	apply(a, logs...)
	require.False(t, a.Halted(), "aggregator halted: %v", a.HaltError())

	require.Equal(t, 1, snapshotCount(t, a, "BTC-USDT"))
	var bestBid, bestAsk, spread, bid10, ask10, bid100, ask100 string
	require.NoError(t, a.db.QueryRow(
		`SELECT best_bid, best_ask, spread_bps, bid_depth_10bps, ask_depth_10bps,
		        bid_depth_100bps, ask_depth_100bps
		 FROM book_snapshots WHERE market_id = 'BTC-USDT'`,
	).Scan(&bestBid, &bestAsk, &spread, &bid10, &ask10, &bid100, &ask100))
	assert.Equal(t, "99.95", bestBid)
	assert.Equal(t, "100.05", bestAsk)
	assert.Equal(t, "10", spread)
	assert.Equal(t, "6", bid10)   // 1+2+3
	assert.Equal(t, "12", ask10)  // 3+4+5
	assert.Equal(t, "10", bid100) // +99.5 的 4
	assert.Equal(t, "18", ask100) // +100.5 的 6
}
