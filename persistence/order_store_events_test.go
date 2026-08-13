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

var matrixTS = int64(1_700_000_000_000_000_000)

func d(f float64) udecimal.Decimal { return udecimal.MustFromFloat64(f) }

// rejectLog builds a reject log the way the engine does: NewRejectLog carries
// identity + reason, and the caller fills in side/price/size/type.
func rejectLog(seqID uint64, marketID, orderID string, userID uint64, reason protocol.RejectReason,
	side common.Side, orderType common.OrderType, price, size udecimal.Decimal, ts int64) *orderlog.OrderBookLog {
	l := orderlog.NewRejectLog(seqID, marketID, orderID, userID, reason, ts)
	l.Side, l.Price, l.Size, l.OrderType = side, price, size, orderType
	return l
}

// orderCase is one event-stream scenario with the expected projection.
type orderCase struct {
	name     string
	logs     []*orderlog.OrderBookLog
	orderID  string
	want     OrderRow // only Price/Qty/FilledQty/RemainingQty/Status are compared
	wantEvts []string // expected event_type sequence (empty = skip check)
	extra    func(t *testing.T, store *OrderStore)
}

func TestOrderStoreEventMatrix(t *testing.T) {
	cases := []orderCase{
		{
			name: "amend_price_and_size",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "a1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewAmendLog(2, "BTC-USDT", "a1", 100, common.Sell, d(30100), d(8), d(30000), d(10), common.Limit, matrixTS+1),
			},
			orderID:  "a1",
			want:     OrderRow{Price: "30100", Qty: "8", FilledQty: "0", RemainingQty: "8", Status: OrderStatusOpen},
			wantEvts: []string{EventTypeNew, EventTypeAmend},
		},
		{
			name: "amend_after_partial_fill",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "a2", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewMatchLog(2, 1, "BTC-USDT", "t", 200, common.Buy, common.IOC, "a2", 100, d(30000), d(5), matrixTS+1),
				// Amend reduces remaining from 5 to 4: qty = filled(5) + remaining(4)
				orderlog.NewAmendLog(3, "BTC-USDT", "a2", 100, common.Sell, d(30000), d(4), d(30000), d(5), common.Limit, matrixTS+2),
			},
			orderID:  "a2",
			want:     OrderRow{Price: "30000", Qty: "9", FilledQty: "5", RemainingQty: "4", Status: OrderStatusPartial},
			wantEvts: []string{EventTypeNew, EventTypeMatch, EventTypeAmend},
		},
		{
			name: "full_fill_single_match",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "f1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewMatchLog(2, 1, "BTC-USDT", "t", 200, common.Buy, common.IOC, "f1", 100, d(30000), d(10), matrixTS+1),
			},
			orderID:  "f1",
			want:     OrderRow{Price: "30000", Qty: "10", FilledQty: "10", RemainingQty: "0", Status: OrderStatusFilled},
			wantEvts: []string{EventTypeNew, EventTypeMatch},
		},
		{
			name: "partial_then_filled",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "f2", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewMatchLog(2, 1, "BTC-USDT", "t1", 200, common.Buy, common.IOC, "f2", 100, d(30000), d(4), matrixTS+1),
				orderlog.NewMatchLog(3, 2, "BTC-USDT", "t2", 201, common.Buy, common.IOC, "f2", 100, d(30000), d(6), matrixTS+2),
			},
			orderID:  "f2",
			want:     OrderRow{Price: "30000", Qty: "10", FilledQty: "10", RemainingQty: "0", Status: OrderStatusFilled},
			wantEvts: []string{EventTypeNew, EventTypeMatch, EventTypeMatch},
			extra: func(t *testing.T, store *OrderStore) {
				trades, err := store.GetOrderTrades("f2")
				require.NoError(t, err)
				require.Len(t, trades, 2)
				assert.Equal(t, uint64(1), trades[0].TradeID)
				assert.Equal(t, uint64(2), trades[1].TradeID)
			},
		},
		{
			name: "fok_reject_insufficient_size",
			logs: []*orderlog.OrderBookLog{
				rejectLog(1, "BTC-USDT", "k1", 100, protocol.RejectReasonInsufficientSize, common.Buy, common.FOK, d(30000), d(10), matrixTS),
			},
			orderID:  "k1",
			want:     OrderRow{Price: "30000", Qty: "10", FilledQty: "0", RemainingQty: "0", Status: OrderStatusRejected},
			wantEvts: []string{EventTypeReject},
		},
		{
			name: "post_only_reject",
			logs: []*orderlog.OrderBookLog{
				rejectLog(1, "BTC-USDT", "p1", 100, protocol.RejectReasonPostOnlyMatch, common.Sell, common.PostOnly, d(30000), d(5), matrixTS),
			},
			orderID:  "p1",
			want:     OrderRow{Price: "30000", Qty: "5", FilledQty: "0", RemainingQty: "0", Status: OrderStatusRejected},
			wantEvts: []string{EventTypeReject},
		},
		{
			name: "market_order_partial_then_residual_reject",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewMatchLog(1, 1, "BTC-USDT", "mk1", 100, common.Buy, common.Market, "mm1", 200, d(30000), d(3), matrixTS),
				orderlog.NewMatchLog(2, 2, "BTC-USDT", "mk1", 100, common.Buy, common.Market, "mm2", 201, d(30010), d(4), matrixTS+1),
				// Remaining 3 unmatched -> residual reject; qty = filled(7) + remaining(3)
				rejectLog(3, "BTC-USDT", "mk1", 100, protocol.RejectReasonNoLiquidity, common.Buy, common.Market, d(30010), d(3), matrixTS+2),
			},
			orderID:  "mk1",
			want:     OrderRow{Price: "30010", Qty: "10", FilledQty: "7", RemainingQty: "0", Status: OrderStatusRejected},
			wantEvts: []string{EventTypeMatch, EventTypeMatch, EventTypeReject},
			extra: func(t *testing.T, store *OrderStore) {
				trades, err := store.GetOrderTrades("mk1")
				require.NoError(t, err)
				require.Len(t, trades, 2)
				assert.Equal(t, "taker", trades[0].Role)
				assert.Equal(t, "30000", trades[0].Price)
				assert.Equal(t, "30010", trades[1].Price)
			},
		},
		{
			// Iceberg replenish emits a second open with only the new visible
			// size; hidden size is not in the log, so qty under-counts the true
			// total. This case documents the simplification.
			name: "iceberg_replenish",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "i1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewMatchLog(2, 1, "BTC-USDT", "t", 200, common.Buy, common.IOC, "i1", 100, d(30000), d(10), matrixTS+1),
				orderlog.NewOpenLog(3, "BTC-USDT", "i1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS+2),
			},
			orderID:  "i1",
			want:     OrderRow{Price: "30000", Qty: "20", FilledQty: "10", RemainingQty: "10", Status: OrderStatusPartial},
			wantEvts: []string{EventTypeNew, EventTypeMatch, EventTypeNew},
		},
		{
			// A duplicate-order-id reject must not clobber the resting order
			// that already owns the ID.
			name: "duplicate_id_reject_does_not_touch_resting_order",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "d1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				rejectLog(2, "BTC-USDT", "d1", 100, protocol.RejectReasonDuplicateID, common.Side(0), common.OrderType(""), udecimal.Decimal{}, udecimal.Decimal{}, matrixTS+1),
			},
			orderID:  "d1",
			want:     OrderRow{Price: "30000", Qty: "10", FilledQty: "0", RemainingQty: "10", Status: OrderStatusOpen},
			wantEvts: []string{EventTypeNew, EventTypeReject},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := NewOrderStore(filepath.Join(t.TempDir(), "orders.db"))
			require.NoError(t, err)
			defer store.Close()

			store.Publish(tc.logs)
			for _, l := range tc.logs {
				orderlog.ReleaseBookLog(l)
			}

			got, err := store.GetOrder(tc.orderID)
			require.NoError(t, err)
			assert.Equal(t, tc.want.Price, got.Price, "price")
			assert.Equal(t, tc.want.Qty, got.Qty, "qty")
			assert.Equal(t, tc.want.FilledQty, got.FilledQty, "filled_qty")
			assert.Equal(t, tc.want.RemainingQty, got.RemainingQty, "remaining_qty")
			assert.Equal(t, tc.want.Status, got.Status, "status")

			if tc.wantEvts != nil {
				events, err := store.GetOrderEvents(tc.orderID)
				require.NoError(t, err)
				require.Len(t, events, len(tc.wantEvts))
				for i, wantType := range tc.wantEvts {
					assert.Equal(t, wantType, events[i].EventType, "event %d", i)
				}
			}

			if tc.extra != nil {
				tc.extra(t, store)
			}
		})
	}
}
