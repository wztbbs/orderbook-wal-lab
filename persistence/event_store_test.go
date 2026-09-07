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

// eventRows reads back the stored journal rows for assertions.
type eventRow struct {
	SeqID     uint64
	EventType string
	Reason    string
	OrderID   string
	Hash      uint64
}

func queryEvents(t *testing.T, store *EventStore, symbol string) []eventRow {
	t.Helper()
	rows, err := store.db.Query(
		`SELECT seq_id, event_type, reason, order_id, hash FROM order_book_events WHERE symbol = ? ORDER BY id`, symbol)
	require.NoError(t, err)
	defer rows.Close()

	var out []eventRow
	for rows.Next() {
		var r eventRow
		var h int64
		require.NoError(t, rows.Scan(&r.SeqID, &r.EventType, &r.Reason, &r.OrderID, &h))
		r.Hash = uint64(h)
		out = append(out, r)
	}
	require.NoError(t, rows.Err())
	return out
}

// TestEventStoreSmoke covers the write -> read-back round trip of the event
// journal: a resting limit order partially filled then canceled, plus an IOC
// taker order whose remainder is rejected.
func TestEventStoreSmoke(t *testing.T) {
	store, err := NewEventStore(filepath.Join(t.TempDir(), "order_book.db"))
	require.NoError(t, err)
	defer store.Close()

	ts := int64(1_700_000_000_000_000_000)

	logs := []*orderlog.OrderBookLog{
		orderlog.NewOpenLog(1, "BTC-USDT", "m1", 100, common.Sell, dec(30000), dec(10), common.Limit, ts),
		orderlog.NewMatchLog(2, 1, "BTC-USDT", "t1", 200, common.Buy, common.IOC, "m1", 100, dec(30000), dec(5), ts+1000),
		orderlog.NewCancelLog(3, "BTC-USDT", "m1", 100, common.Sell, dec(30000), dec(5), common.Limit, ts+2000),
	}
	takerReject := orderlog.NewRejectLog(4, "BTC-USDT", "t1", 200, protocol.RejectReasonNoLiquidity, ts+3000)
	takerReject.Side, takerReject.Price, takerReject.Size, takerReject.OrderType = common.Buy, dec(30000), dec(5), common.IOC
	logs = append(logs, takerReject)

	head := chainRoll(0, logs...)
	store.Publish(logs)
	for _, l := range logs {
		orderlog.ReleaseBookLog(l)
	}
	require.NoError(t, store.Flush()) // 异步写盘：先落库再断言

	events := queryEvents(t, store, "BTC-USDT")
	require.Len(t, events, 4)
	assert.Equal(t, EventTypeNew, events[0].EventType)
	assert.Equal(t, EventTypeMatch, events[1].EventType)
	assert.Equal(t, EventTypeCancel, events[2].EventType)
	assert.Equal(t, EventTypeReject, events[3].EventType)
	assert.Equal(t, string(protocol.RejectReasonNoLiquidity), events[3].Reason)

	// Stored chain head matches the rolled head
	stored, err := store.LastEventHash("BTC-USDT")
	require.NoError(t, err)
	assert.Equal(t, head, stored)
	assert.NotZero(t, head)
}

// chainRoll assigns PrevHash/Hash to a batch of logs the way OrderBook.publish
// does, starting from the given chain head, and returns the new head.
func chainRoll(head uint64, logs ...*orderlog.OrderBookLog) uint64 {
	for _, l := range logs {
		l.PrevHash = head
		l.Hash = orderlog.ChainHash(head, l)
		head = l.Hash
	}
	return head
}

// TestEventStoreIdempotentReplay verifies the (symbol, seq_id) idempotency key:
// republished replay events are deduplicated (no double rows), and a same-key
// event with a different chain hash is counted as a divergence mismatch.
func TestEventStoreIdempotentReplay(t *testing.T) {
	store, err := NewEventStore(filepath.Join(t.TempDir(), "order_book.db"))
	require.NoError(t, err)
	defer store.Close()

	ts := int64(1_700_000_000_000_000_000)

	build := func() ([]*orderlog.OrderBookLog, uint64) {
		logs := []*orderlog.OrderBookLog{
			orderlog.NewOpenLog(1, "BTC-USDT", "m1", 100, common.Sell, dec(30000), dec(10), common.Limit, ts),
			orderlog.NewMatchLog(2, 1, "BTC-USDT", "t1", 200, common.Buy, common.IOC, "m1", 100, dec(30000), dec(10), ts+1000),
		}
		return logs, chainRoll(0, logs...)
	}

	// Original run
	logs, head := build()
	store.Publish(logs)
	for _, l := range logs {
		orderlog.ReleaseBookLog(l)
	}

	// Replay: identical events republished — must be deduplicated
	logs2, _ := build()
	store.Publish(logs2)
	for _, l := range logs2 {
		orderlog.ReleaseBookLog(l)
	}
	require.NoError(t, store.Flush())

	events := queryEvents(t, store, "BTC-USDT")
	assert.Len(t, events, 2) // not 4
	assert.Equal(t, int64(0), store.MismatchCount())

	// Stored chain head matches the rolled head
	stored, err := store.LastEventHash("BTC-USDT")
	require.NoError(t, err)
	assert.Equal(t, head, stored)
	assert.NotZero(t, head)

	// Diverged replay: same (symbol, seq_id) but different content/hash
	bad := orderlog.NewMatchLog(2, 1, "BTC-USDT", "t1", 200, common.Buy, common.IOC, "m1", 100, dec(30000), dec(9), ts+1000)
	// prev for seq 2 = hash of seq 1 from the original run
	seq1 := orderlog.NewOpenLog(1, "BTC-USDT", "m1", 100, common.Sell, dec(30000), dec(10), common.Limit, ts)
	seq1Hash := orderlog.ChainHash(0, seq1)
	bad.PrevHash = seq1Hash
	bad.Hash = orderlog.ChainHash(seq1Hash, bad)
	store.Publish([]*orderlog.OrderBookLog{bad})
	orderlog.ReleaseBookLog(bad)
	orderlog.ReleaseBookLog(seq1)
	require.NoError(t, store.Flush())

	assert.Equal(t, int64(1), store.MismatchCount())
	// Diverged row was rejected: still only the original 2 rows
	assert.Len(t, queryEvents(t, store, "BTC-USDT"), 2)
}
