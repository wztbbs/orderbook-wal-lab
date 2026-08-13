package persistence

import (
	"path/filepath"
	"testing"

	"github.com/quagmt/udecimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
)

func dec(f float64) udecimal.Decimal { return udecimal.MustFromFloat64(f) }

// TestOrderStoreSmoke covers the full write -> query round trip of the 6 interfaces:
// a resting limit order partially filled then canceled, plus an IOC taker order.
func TestOrderStoreSmoke(t *testing.T) {
	store, err := NewOrderStore(filepath.Join(t.TempDir(), "orders.db"))
	require.NoError(t, err)
	defer store.Close()

	ts := int64(1_700_000_000_000_000_000)

	// Maker limit order opens, partially fills (5 of 10), then is canceled.
	maker := []*orderlog.OrderBookLog{
		orderlog.NewOpenLog(1, "BTC-USDT", "m1", 100, common.Sell, dec(30000), dec(10), common.Limit, ts),
		orderlog.NewMatchLog(2, 1, "BTC-USDT", "t1", 200, common.Buy, common.IOC, "m1", 100, dec(30000), dec(5), ts+1000),
		orderlog.NewCancelLog(3, "BTC-USDT", "m1", 100, common.Sell, dec(30000), dec(5), common.Limit, ts+2000),
	}
	// Taker IOC: fills 5, remainder rejected with no_liquidity.
	takerReject := orderlog.NewRejectLog(4, "BTC-USDT", "t1", 200, protocol.RejectReasonNoLiquidity, ts+3000)
	takerReject.Side, takerReject.Price, takerReject.Size, takerReject.OrderType = common.Buy, dec(30000), dec(5), common.IOC
	maker = append(maker, takerReject)

	store.Publish(maker)
	// The constructors came from the pool; release them as the engine would.
	for _, l := range maker {
		orderlog.ReleaseBookLog(l)
	}

	// get_order: maker snapshot
	m1, err := store.GetOrder("m1")
	require.NoError(t, err)
	assert.Equal(t, uint64(100), m1.UserID)
	assert.Equal(t, "BTC-USDT", m1.Symbol)
	assert.Equal(t, "10", m1.Qty)
	assert.Equal(t, "5", m1.FilledQty)
	assert.Equal(t, "0", m1.RemainingQty)
	assert.Equal(t, OrderStatusCanceled, m1.Status)

	// get_order: taker snapshot (no open event; built from match + reject)
	t1, err := store.GetOrder("t1")
	require.NoError(t, err)
	assert.Equal(t, "5", t1.FilledQty)
	assert.Equal(t, OrderStatusRejected, t1.Status)

	// get_order_events: maker timeline
	events, err := store.GetOrderEvents("m1")
	require.NoError(t, err)
	require.Len(t, events, 3)
	assert.Equal(t, EventTypeNew, events[0].EventType)
	assert.Equal(t, EventTypeMatch, events[1].EventType)
	assert.Equal(t, EventTypeCancel, events[2].EventType)

	// get_order_events: taker timeline carries the reject reason
	tEvents, err := store.GetOrderEvents("t1")
	require.NoError(t, err)
	require.Len(t, tEvents, 2)
	assert.Equal(t, string(protocol.RejectReasonNoLiquidity), tEvents[1].Reason)

	// get_order_trades: same fill visible from both sides with correct roles
	mTrades, err := store.GetOrderTrades("m1")
	require.NoError(t, err)
	require.Len(t, mTrades, 1)
	assert.Equal(t, "maker", mTrades[0].Role)
	assert.Equal(t, "30000", mTrades[0].Price)
	assert.Equal(t, "5", mTrades[0].Qty)

	tTrades, err := store.GetOrderTrades("t1")
	require.NoError(t, err)
	require.Len(t, tTrades, 1)
	assert.Equal(t, "taker", tTrades[0].Role)

	// get_market_trades: time range filter
	inRange, err := store.GetMarketTrades("BTC-USDT", ts, ts+1000)
	require.NoError(t, err)
	assert.Len(t, inRange, 1)
	outOfRange, err := store.GetMarketTrades("BTC-USDT", ts+2000, ts+9000)
	require.NoError(t, err)
	assert.Empty(t, outOfRange)

	// find_orders: user + time range
	found, err := store.FindOrders(OrderFilter{UserID: 100, TimeStart: ts, TimeEnd: ts + 500})
	require.NoError(t, err)
	require.Len(t, found, 1)
	assert.Equal(t, "m1", found[0].OrderID)

	// get_user_open_orders: nothing open for user 100, everything canceled
	open, err := store.GetUserOpenOrders(100, "BTC-USDT")
	require.NoError(t, err)
	assert.Empty(t, open)

	// reopen the store: projection state preloads and keeps updating
	store.Close()
	store2, err := NewOrderStore(filepath.Join(t.TempDir(), "orders2.db"))
	require.NoError(t, err)
	defer store2.Close()

	store2.Publish([]*orderlog.OrderBookLog{
		orderlog.NewOpenLog(1, "BTC-USDT", "x1", 100, common.Buy, dec(29900), dec(3), common.Limit, ts),
	})
	open2, err := store2.GetUserOpenOrders(100, "")
	require.NoError(t, err)
	require.Len(t, open2, 1)
	assert.Equal(t, "x1", open2[0].OrderID)
	assert.Equal(t, OrderStatusOpen, open2[0].Status)
}
