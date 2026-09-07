package accounts

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
	"orderbook-wal-lab/persistence"

	"github.com/quagmt/udecimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// apply 把订单簿事件翻译成账户事件并同步应用（等价于 relay + stream 投递，
// 测试里绕过 channel 直接驱动 Ledger）。
func apply(l *Ledger, logs ...*orderlog.OrderBookLog) {
	evs := make([]Event, 0, len(logs))
	for _, lg := range logs {
		evs = append(evs, eventFromLog(lg))
	}
	l.Apply(evs)
}

// 测试专用库路径（相对 accounts 包目录，即 go test 的工作目录）：
// 与生产的 data/ledger.db、data/order_book.db 并列，落在工程根的 data/ 下，
// 跑完保留供人工检查。
const (
	testLedgerDB = "../data/ledger_test.db"
	testEventDB  = "../data/order_book_test.db"
)

// resetTestDB 在用例开始时清空测试库：整个文件删掉，等价于清空
// ledger_entries / account_balances / consumer_offsets / order_book_events
// 等所有表，同时避免复用旧文件带来的 seq 幂等假绿。用例结束不清理，
// 数据留在库里供 sqlite3 手动观察。
func resetTestDB(t *testing.T, path string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	for _, p := range []string{path, path + "-journal", path + "-wal", path + "-shm"} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
}

func newTestLedger(t *testing.T) *Ledger {
	resetTestDB(t, testLedgerDB)
	l, err := NewLedger(testLedgerDB)
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })
	return l
}

// newTestEventStore 打开测试事件库（生产的 data/order_book.db 的测试对应物），
// 让测试里的订单簿事件也真实落库，跑完可用 sqlite3 查看 order_book_events 表。
func newTestEventStore(t *testing.T) *persistence.EventStore {
	resetTestDB(t, testEventDB)
	s, err := persistence.NewEventStore(testEventDB)
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })
	return s
}

// TestLedgerSettleAndUnfreeze covers the full TCC lifecycle at entry level:
// freeze both sides, settle a fill with price improvement, cancel the rest.
func TestLedgerSettleAndUnfreeze(t *testing.T) {
	l := newTestLedger(t)

	// buyer has 500000 USDT, seller has 10 BTC
	require.NoError(t, l.Deposit(1, "USDT", dec(500000), testTS))
	require.NoError(t, l.Deposit(2, "BTC", dec(10), testTS))

	// Try: buyer bids 2 @ 50100 (freeze 100200), seller asks 10 @ 50000
	require.NoError(t, l.Freeze(1, "BTC-USDT", "b1", "USDT", dec(100200), dec(50100), dec(2), testTS))
	require.NoError(t, l.Freeze(2, "BTC-USDT", "s1", "BTC", dec(10), dec(50000), dec(10), testTS))

	avail, frozen, err := l.GetBalance(1, "USDT")
	require.NoError(t, err)
	assert.Equal(t, "399800", avail.String())
	assert.Equal(t, "100200", frozen.String())

	// Confirm: fill 2 @ 50000 (buyer gets 100*2 price-improvement refund)
	match := orderlog.NewMatchLog(1, 1, "BTC-USDT", "b1", 1, common.Buy, common.Limit, "s1", 2, dec(50000), dec(2), testTS)
	chain(0, match)
	apply(l, match)
	require.False(t, l.Halted())

	avail, frozen, err = l.GetBalance(1, "USDT")
	require.NoError(t, err)
	assert.Equal(t, "400000", avail.String()) // 399800 + 200 refund
	assert.Equal(t, "0", frozen.String())     // fully filled at order price
	btc, _, err := l.GetBalance(1, "BTC")
	require.NoError(t, err)
	assert.Equal(t, "2", btc.String())

	sellerBTCAvail, sellerBTCFrozen, err := l.GetBalance(2, "BTC")
	require.NoError(t, err)
	assert.Equal(t, "0", sellerBTCAvail.String())
	assert.Equal(t, "8", sellerBTCFrozen.String())
	sellerUSDT, _, err := l.GetBalance(2, "USDT")
	require.NoError(t, err)
	assert.Equal(t, "100000", sellerUSDT.String())

	// Cancel: seller cancels the remaining 8 BTC (chained after the match)
	cancel := orderlog.NewCancelLog(2, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(8), common.Limit, testTS)
	chain(match.Hash, cancel)
	apply(l, cancel)
	require.False(t, l.Halted())

	sellerBTCAvail, sellerBTCFrozen, err = l.GetBalance(2, "BTC")
	require.NoError(t, err)
	assert.Equal(t, "8", sellerBTCAvail.String())
	assert.Equal(t, "0", sellerBTCFrozen.String())
}

func TestLedgerFreezeInsufficient(t *testing.T) {
	l := newTestLedger(t)
	require.NoError(t, l.Deposit(1, "USDT", dec(100), testTS))
	err := l.Freeze(1, "BTC-USDT", "b1", "USDT", dec(101), dec(101), dec(1), testTS)
	assert.ErrorIs(t, err, ErrInsufficientBalance)
}

// TestLedgerReplayDedup: re-published events (engine replay after crash) are
// skipped via consumer_offsets — balances must not change.
func TestLedgerReplayDedup(t *testing.T) {
	l := newTestLedger(t)
	require.NoError(t, l.Deposit(1, "USDT", dec(1000), testTS))
	require.NoError(t, l.Deposit(2, "BTC", dec(10), testTS))
	require.NoError(t, l.Freeze(1, "BTC-USDT", "b1", "USDT", dec(500), dec(500), dec(1), testTS))
	require.NoError(t, l.Freeze(2, "BTC-USDT", "s1", "BTC", dec(1), dec(500), dec(1), testTS))

	build := func() *orderlog.OrderBookLog {
		m := orderlog.NewMatchLog(1, 1, "BTC-USDT", "b1", 1, common.Buy, common.Limit, "s1", 2, dec(500), dec(1), testTS)
		chain(0, m)
		return m
	}

	apply(l, build())
	apply(l, build()) // replay duplicate
	require.False(t, l.Halted())

	avail, _, err := l.GetBalance(2, "USDT")
	require.NoError(t, err)
	assert.Equal(t, "500", avail.String()) // settled exactly once
}

func TestLedgerGapHalts(t *testing.T) {
	l := newTestLedger(t)
	require.NoError(t, l.Deposit(2, "BTC", dec(10), testTS))
	require.NoError(t, l.Freeze(2, "BTC-USDT", "s1", "BTC", dec(10), dec(50000), dec(10), testTS))

	// seq 1 applied, then seq 3 arrives (seq 2 missing) -> halt
	e1 := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	chain(0, e1)
	apply(l, e1)
	require.False(t, l.Halted())

	e3 := orderlog.NewCancelLog(3, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	chain(2, e3) // chained as if seq 2 existed
	apply(l, e3)
	assert.True(t, l.Halted())
	assert.ErrorContains(t, l.HaltError(), "event gap")
}

func TestLedgerChainBreakHalts(t *testing.T) {
	l := newTestLedger(t)
	require.NoError(t, l.Deposit(2, "BTC", dec(10), testTS))
	require.NoError(t, l.Freeze(2, "BTC-USDT", "s1", "BTC", dec(10), dec(50000), dec(10), testTS))

	e1 := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	head := chain(0, e1)
	apply(l, e1)
	require.False(t, l.Halted())

	// seq 2 with a wrong PrevHash — chain broken
	e2 := orderlog.NewCancelLog(2, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	e2.PrevHash = head + 1
	e2.Hash = orderlog.ChainHash(e2.PrevHash, e2)
	apply(l, e2)
	assert.True(t, l.Halted())
	assert.ErrorContains(t, l.HaltError(), "hash chain broken")
}

// TestLedgerAmendAdjust: amending a resting sell order re-targets the freeze.
func TestLedgerAmendAdjust(t *testing.T) {
	l := newTestLedger(t)
	require.NoError(t, l.Deposit(2, "BTC", dec(12), testTS))
	require.NoError(t, l.Freeze(2, "BTC-USDT", "s1", "BTC", dec(10), dec(50000), dec(10), testTS))

	open := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	// amend down to 5: release 5 BTC
	amendDown := orderlog.NewAmendLog(2, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(5), dec(50000), dec(10), common.Limit, testTS)
	// amend up to 12: freeze 7 more
	amendUp := orderlog.NewAmendLog(3, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(12), dec(50000), dec(5), common.Limit, testTS)
	chain(0, open, amendDown, amendUp)
	apply(l, open, amendDown, amendUp)
	require.False(t, l.Halted())

	avail, frozen, err := l.GetBalance(2, "BTC")
	require.NoError(t, err)
	assert.Equal(t, "0", avail.String())
	assert.Equal(t, "12", frozen.String())
}

// TestReconcile: balanced books pass; a corrupted projection row is flagged.
func TestReconcile(t *testing.T) {
	l := newTestLedger(t)
	require.NoError(t, l.Deposit(1, "USDT", dec(1000), testTS))
	require.NoError(t, l.Freeze(1, "BTC-USDT", "b1", "USDT", dec(500), dec(500), dec(1), testTS))

	reports, err := l.Reconcile()
	require.NoError(t, err)
	for _, r := range reports {
		assert.Contains(t, r, ReconBalanced, "unexpected mismatch: %s", r)
	}

	// Corrupt the projection directly; reconciliation must catch it.
	_, err = l.db.Exec(`UPDATE account_balances SET available = '999999' WHERE user_id = 1 AND asset = 'USDT'`)
	require.NoError(t, err)

	reports, err = l.Reconcile()
	require.NoError(t, err)
	foundMismatch := false
	for _, r := range reports {
		if strings.Contains(r, ReconMismatch) {
			foundMismatch = true
		}
	}
	assert.True(t, foundMismatch, "corrupted balance must be flagged")
}

// TestGatewayEngineEndToEnd runs a real matching engine wired through
// relay + stream: the engine publishes to the relay (journaling into the
// test event store), the ledger consumes account events off the stream, and
// the gateway is the funding gate. Insufficient funds are refused before
// matching, a partial IOC fill settles exactly the filled part, and the taker
// remainder is released by the reject event.
func TestGatewayEngineEndToEnd(t *testing.T) {
	ledger := newTestLedger(t)
	stream := NewStream(1024)
	t.Cleanup(stream.Close)
	engine := matching.NewMatchingEngine(orderlog.NewRelay(newTestEventStore(t), NewStreamSink(stream)))
	go ledger.Run(stream)
	gw := NewGateway(engine, ledger)
	ctx := context.Background()

	_, err := engine.AddOrderBook("admin", "BTC-USDT")
	require.NoError(t, err)

	require.NoError(t, ledger.Deposit(1, "USDT", dec(500000), testTS))
	require.NoError(t, ledger.Deposit(2, "BTC", dec(5), testTS))

	// insufficient funds: refused at the gateway, never reaches the engine
	err = gw.PlaceOrder(ctx, "BTC-USDT", &protocol.PlaceOrderCommand{
		OrderID: "broke-1", Side: common.Buy, OrderType: common.Limit,
		Price: "999999999", Size: "10", UserID: 1,
	})
	assert.ErrorIs(t, err, ErrInsufficientBalance)

	// seller rests 5 @ 50000
	require.NoError(t, gw.PlaceOrder(ctx, "BTC-USDT", &protocol.PlaceOrderCommand{
		OrderID: "s1", Side: common.Sell, OrderType: common.Limit,
		Price: "50000", Size: "5", UserID: 2,
	}))
	// buyer IOC 3 @ 50100 -> fills 3 @ 50000, refund 100*3
	require.NoError(t, gw.PlaceOrder(ctx, "BTC-USDT", &protocol.PlaceOrderCommand{
		OrderID: "b1", Side: common.Buy, OrderType: common.IOC,
		Price: "50100", Size: "3", UserID: 1,
	}))
	// buyer IOC 3 more @ 50100 -> only 2 left on the book; remainder rejected
	// and its freeze must be released by the reject event
	require.NoError(t, gw.PlaceOrder(ctx, "BTC-USDT", &protocol.PlaceOrderCommand{
		OrderID: "b2", Side: common.Buy, OrderType: common.IOC,
		Price: "50100", Size: "3", UserID: 1,
	}))

	require.Eventually(t, func() bool {
		stats, err := engine.OrderBook("BTC-USDT").GetStats()
		return err == nil && stats.AskOrderCount == 0
	}, 2*time.Second, 20*time.Millisecond)

	require.False(t, ledger.Halted(), "ledger halted: %v", ledger.HaltError())

	// buyer: b1 freeze 150300 -> settle 3 @ 50000 (refund 300);
	// b2 freeze 150300 -> settle 2 @ 50000 (refund 200), remainder 50100
	// released by the reject event.
	// available = 500000 - 150300 - 150300 + 300 + 200 + 50100 = 250000
	// 账户消费走 stream（异步），等事件流追上再断言
	require.Eventually(t, func() bool {
		avail, frozen, err := ledger.GetBalance(1, "USDT")
		return err == nil && avail.String() == "250000" && frozen.IsZero()
	}, 2*time.Second, 10*time.Millisecond)

	usdtAvail, usdtFrozen, err := ledger.GetBalance(1, "USDT")
	require.NoError(t, err)
	assert.Equal(t, "250000", usdtAvail.String())
	assert.Equal(t, "0", usdtFrozen.String())

	btc, _, err := ledger.GetBalance(1, "BTC")
	require.NoError(t, err)
	assert.Equal(t, "5", btc.String())

	// seller: 5 BTC sold @ 50000
	usdt, _, err := ledger.GetBalance(2, "USDT")
	require.NoError(t, err)
	assert.Equal(t, "250000", usdt.String())
	_, sellerFrozenBTC, err := ledger.GetBalance(2, "BTC")
	require.NoError(t, err)
	assert.Equal(t, "0", sellerFrozenBTC.String())
}

// TestRelayPipeline verifies the relay order — journal first, then account
// notification — and that the ledger consumes account events off the stream.
func TestRelayPipeline(t *testing.T) {
	ledger := newTestLedger(t)
	require.NoError(t, ledger.Deposit(2, "BTC", dec(10), testTS))
	require.NoError(t, ledger.Freeze(2, "BTC-USDT", "s1", "BTC", dec(10), dec(50000), dec(10), testTS))

	stream := NewStream(16)
	t.Cleanup(stream.Close)
	journal := orderlog.NewMemoryPublishLog()
	relay := orderlog.NewRelay(journal, NewStreamSink(stream))
	go ledger.Run(stream)

	open := orderlog.NewOpenLog(1, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	cancel := orderlog.NewCancelLog(2, "BTC-USDT", "s1", 2, common.Sell, dec(50000), dec(10), common.Limit, testTS)
	chain(0, open, cancel)
	relay.Publish([]*orderlog.OrderBookLog{open})
	relay.Publish([]*orderlog.OrderBookLog{cancel})

	// journal 收到原始订单簿事件
	assert.Equal(t, 2, journal.Count())

	// 账户经事件流消费：撤单后冻结释放
	require.Eventually(t, func() bool {
		avail, frozen, err := ledger.GetBalance(2, "BTC")
		return err == nil && avail.String() == "10" && frozen.IsZero()
	}, 2*time.Second, 10*time.Millisecond)
	require.False(t, ledger.Halted(), "ledger halted: %v", ledger.HaltError())
}
