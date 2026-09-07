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

// eventCase is one event-stream scenario with the expected stored event types.
type eventCase struct {
	name     string
	logs     []*orderlog.OrderBookLog
	wantEvts []string
}

// TestEventStoreEventMatrix verifies that every engine scenario is journaled
// as the expected sequence of stored event types, in order.
func TestEventStoreEventMatrix(t *testing.T) {
	cases := []eventCase{
		{
			name: "amend_price_and_size",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "a1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewAmendLog(2, "BTC-USDT", "a1", 100, common.Sell, d(30100), d(8), d(30000), d(10), common.Limit, matrixTS+1),
			},
			wantEvts: []string{EventTypeNew, EventTypeAmend},
		},
		{
			name: "amend_after_partial_fill",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "a2", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewMatchLog(2, 1, "BTC-USDT", "t", 200, common.Buy, common.IOC, "a2", 100, d(30000), d(5), matrixTS+1),
				orderlog.NewAmendLog(3, "BTC-USDT", "a2", 100, common.Sell, d(30000), d(4), d(30000), d(5), common.Limit, matrixTS+2),
			},
			wantEvts: []string{EventTypeNew, EventTypeMatch, EventTypeAmend},
		},
		{
			name: "full_fill_single_match",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "f1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewMatchLog(2, 1, "BTC-USDT", "t", 200, common.Buy, common.IOC, "f1", 100, d(30000), d(10), matrixTS+1),
			},
			wantEvts: []string{EventTypeNew, EventTypeMatch},
		},
		{
			name: "partial_then_filled",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "f2", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewMatchLog(2, 1, "BTC-USDT", "t1", 200, common.Buy, common.IOC, "f2", 100, d(30000), d(4), matrixTS+1),
				orderlog.NewMatchLog(3, 2, "BTC-USDT", "t2", 201, common.Buy, common.IOC, "f2", 100, d(30000), d(6), matrixTS+2),
			},
			wantEvts: []string{EventTypeNew, EventTypeMatch, EventTypeMatch},
		},
		{
			name: "fok_reject_insufficient_size",
			logs: []*orderlog.OrderBookLog{
				rejectLog(1, "BTC-USDT", "k1", 100, protocol.RejectReasonInsufficientSize, common.Buy, common.FOK, d(30000), d(10), matrixTS),
			},
			wantEvts: []string{EventTypeReject},
		},
		{
			name: "post_only_reject",
			logs: []*orderlog.OrderBookLog{
				rejectLog(1, "BTC-USDT", "p1", 100, protocol.RejectReasonPostOnlyMatch, common.Sell, common.PostOnly, d(30000), d(5), matrixTS),
			},
			wantEvts: []string{EventTypeReject},
		},
		{
			name: "market_order_partial_then_residual_reject",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewMatchLog(1, 1, "BTC-USDT", "mk1", 100, common.Buy, common.Market, "mm1", 200, d(30000), d(3), matrixTS),
				orderlog.NewMatchLog(2, 2, "BTC-USDT", "mk1", 100, common.Buy, common.Market, "mm2", 201, d(30010), d(4), matrixTS+1),
				rejectLog(3, "BTC-USDT", "mk1", 100, protocol.RejectReasonNoLiquidity, common.Buy, common.Market, d(30010), d(3), matrixTS+2),
			},
			wantEvts: []string{EventTypeMatch, EventTypeMatch, EventTypeReject},
		},
		{
			// Iceberg replenish emits a second open with only the new visible size.
			name: "iceberg_replenish",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "i1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				orderlog.NewMatchLog(2, 1, "BTC-USDT", "t", 200, common.Buy, common.IOC, "i1", 100, d(30000), d(10), matrixTS+1),
				orderlog.NewOpenLog(3, "BTC-USDT", "i1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS+2),
			},
			wantEvts: []string{EventTypeNew, EventTypeMatch, EventTypeNew},
		},
		{
			// A duplicate-order-id reject is journaled alongside the resting
			// order's open event; the timeline stays complete.
			name: "duplicate_id_reject_journaled",
			logs: []*orderlog.OrderBookLog{
				orderlog.NewOpenLog(1, "BTC-USDT", "d1", 100, common.Sell, d(30000), d(10), common.Limit, matrixTS),
				rejectLog(2, "BTC-USDT", "d1", 100, protocol.RejectReasonDuplicateID, common.Side(0), common.OrderType(""), udecimal.Decimal{}, udecimal.Decimal{}, matrixTS+1),
			},
			wantEvts: []string{EventTypeNew, EventTypeReject},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := NewEventStore(filepath.Join(t.TempDir(), "order_book.db"))
			require.NoError(t, err)
			defer store.Close()

			chainRoll(0, tc.logs...)
			store.Publish(tc.logs)
			for _, l := range tc.logs {
				orderlog.ReleaseBookLog(l)
			}
			require.NoError(t, store.Flush())

			events := queryEvents(t, store, "BTC-USDT")
			require.Len(t, events, len(tc.wantEvts))
			for i, wantType := range tc.wantEvts {
				assert.Equal(t, wantType, events[i].EventType, "event %d", i)
			}
		})
	}
}
