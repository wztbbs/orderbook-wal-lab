package orderlog

import (
	"encoding/binary"
	"encoding/json"
	"hash/fnv"
	"sync"
	"time"

	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
)

// PublishLog is an interface for publishing order book logs (trades, opens, cancels).
//
// IMPORTANT: Implementations must either:
//  1. Process logs synchronously before returning, OR
//  2. Clone the BookLog data before returning
//
// The caller recycles BookLog objects to a sync.Pool after Publish returns,
// so any asynchronous processing must work with cloned data.
type PublishLog interface {
	// Publish publishes order book logs. The slice comes from logSlicePool.
	Publish([]*OrderBookLog)
}

// OrderBookLog represents an event in the order book.
// SequenceID is a globally increasing ID for every event, used for ordering,
// deduplication, and rebuild synchronization in downstream systems.
// Use LogType to determine if the event affects order book state:
// - Open, Match, Cancel, Amend: affect order book state
// - Reject: does not affect order book state
type OrderBookLog struct {
	SeqID        uint64                `json:"seq_id"`
	TradeID      uint64                `json:"trade_id,omitempty"` // Sequential trade ID, only set for Match events
	Type         protocol.LogType      `json:"type"`               // Event type: open, match, cancel, amend, reject
	MarketID     string                `json:"market_id"`
	Side         common.Side           `json:"side"`
	Price        udecimal.Decimal      `json:"price"`
	Size         udecimal.Decimal      `json:"size"`
	Amount       udecimal.Decimal      `json:"amount,omitempty"` // Price * Size, only set for Match events
	OldPrice     udecimal.Decimal      `json:"old_price,omitempty"`
	OldSize      udecimal.Decimal      `json:"old_size,omitempty"`
	OrderID      string                `json:"order_id"`
	UserID       uint64                `json:"user_id"`
	OrderType    common.OrderType      `json:"order_type,omitempty"` // Order type: limit, market, ioc, fok
	MakerOrderID string                `json:"maker_order_id,omitempty"`
	MakerUserID  uint64                `json:"maker_user_id,omitempty"`
	RejectReason protocol.RejectReason `json:"reject_reason,omitempty"` // Reason for rejection, only set for Reject events
	Timestamp    int64                 `json:"timestamp"`               // Command timestamp for determinism
	CreatedAt    time.Time             `json:"created_at"`

	// Hash chain fields. PrevHash is the Hash of the previous event on the same
	// market (0 for the first event after genesis/snapshot restore); Hash covers
	// PrevHash + all semantic fields above. Any missing, duplicated, reordered,
	// or altered event breaks the chain. CreatedAt is wall-clock and therefore
	// deliberately excluded from the hash input.
	PrevHash uint64 `json:"prev_hash,omitempty"`
	Hash     uint64 `json:"hash,omitempty"`
}

// chainContent is the canonical semantic view of an event used as hash input.
// Only deterministic fields are included — replayed events must reproduce the
// exact same hash as the original run.
type chainContent struct {
	SeqID        uint64                `json:"seq_id"`
	TradeID      uint64                `json:"trade_id,omitempty"`
	Type         protocol.LogType      `json:"type"`
	MarketID     string                `json:"market_id"`
	Side         common.Side           `json:"side"`
	Price        udecimal.Decimal      `json:"price"`
	Size         udecimal.Decimal      `json:"size"`
	Amount       udecimal.Decimal      `json:"amount,omitempty"`
	OldPrice     udecimal.Decimal      `json:"old_price,omitempty"`
	OldSize      udecimal.Decimal      `json:"old_size,omitempty"`
	OrderID      string                `json:"order_id"`
	UserID       uint64                `json:"user_id"`
	OrderType    common.OrderType      `json:"order_type,omitempty"`
	MakerOrderID string                `json:"maker_order_id,omitempty"`
	MakerUserID  uint64                `json:"maker_user_id,omitempty"`
	RejectReason protocol.RejectReason `json:"reject_reason,omitempty"`
	Timestamp    int64                 `json:"timestamp"`
}

// ChainHash computes H(prev, event): FNV-1a over prev chained with the event's
// canonical semantic content. The chain head (latest Hash) is a compact
// fingerprint of the market's entire event history.
func ChainHash(prev uint64, l *OrderBookLog) uint64 {
	h := fnv.New64a()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], prev)
	_, _ = h.Write(b[:])
	// struct field order is fixed, so JSON is a deterministic encoding here
	payload, _ := json.Marshal(chainContent{
		SeqID:        l.SeqID,
		TradeID:      l.TradeID,
		Type:         l.Type,
		MarketID:     l.MarketID,
		Side:         l.Side,
		Price:        l.Price,
		Size:         l.Size,
		Amount:       l.Amount,
		OldPrice:     l.OldPrice,
		OldSize:      l.OldSize,
		OrderID:      l.OrderID,
		UserID:       l.UserID,
		OrderType:    l.OrderType,
		MakerOrderID: l.MakerOrderID,
		MakerUserID:  l.MakerUserID,
		RejectReason: l.RejectReason,
		Timestamp:    l.Timestamp,
	})
	_, _ = h.Write(payload)
	return h.Sum64()
}

var bookLogPool = sync.Pool{
	New: func() any {
		return new(OrderBookLog)
	},
}

func acquireBookLog() *OrderBookLog {
	return bookLogPool.Get().(*OrderBookLog)
}

// ReleaseBookLog resets the log and returns it to the pool.
// The caller must not touch the log after releasing it.
func ReleaseBookLog(log *OrderBookLog) {
	// Reset structure to zero values.
	// For decimal.Decimal, the zero value (nil internal pointer) represents 0, which is valid.
	*log = OrderBookLog{}
	bookLogPool.Put(log)
}

// logSlicePool pools the *[]*OrderBookLog pointers to reduce allocations.
var logSlicePool = sync.Pool{
	New: func() any {
		s := make([]*OrderBookLog, 0, 8)
		return &s
	},
}

// AcquireLogSlice returns a pooled empty log slice ready for appending.
func AcquireLogSlice() *[]*OrderBookLog {
	return logSlicePool.Get().(*[]*OrderBookLog)
}

// ReleaseLogSlice clears the slice and returns it to the pool.
// Logs in the slice should be released via ReleaseBookLog before this call.
func ReleaseLogSlice(ps *[]*OrderBookLog) {
	s := *ps
	// Clear the slice but keep capacity for reuse.
	*ps = s[:0]
	logSlicePool.Put(ps)
}

func NewOpenLog(seqID uint64, marketID string, orderID string, userID uint64, side common.Side, price, size udecimal.Decimal, orderType common.OrderType, timestamp int64) *OrderBookLog {
	log := acquireBookLog()
	log.SeqID = seqID
	log.Type = protocol.LogTypeOpen
	log.MarketID = marketID
	log.Side = side
	log.Price = price
	log.Size = size
	log.OrderID = orderID
	log.UserID = userID
	log.OrderType = orderType
	log.Timestamp = timestamp
	log.CreatedAt = time.Now().UTC()
	return log
}

func NewMatchLog(seqID uint64, tradeID uint64, marketID string, takerID string, takerUserID uint64, takerSide common.Side, takerType common.OrderType, makerID string, makerUserID uint64, price udecimal.Decimal, size udecimal.Decimal, timestamp int64) *OrderBookLog {
	log := acquireBookLog()
	log.SeqID = seqID
	log.TradeID = tradeID
	log.Type = protocol.LogTypeMatch
	log.MarketID = marketID
	log.Side = takerSide
	log.Price = price
	log.Size = size
	log.Amount = price.Mul(size)
	log.OrderID = takerID
	log.UserID = takerUserID
	log.OrderType = takerType
	log.MakerOrderID = makerID
	log.MakerUserID = makerUserID
	log.Timestamp = timestamp
	log.CreatedAt = time.Now().UTC()
	return log
}

func NewCancelLog(seqID uint64, marketID string, orderID string, userID uint64, side common.Side, price, size udecimal.Decimal, orderType common.OrderType, timestamp int64) *OrderBookLog {
	log := acquireBookLog()
	log.SeqID = seqID
	log.Type = protocol.LogTypeCancel
	log.MarketID = marketID
	log.Side = side
	log.Price = price
	log.Size = size
	log.OrderID = orderID
	log.UserID = userID
	log.OrderType = orderType
	log.Timestamp = timestamp
	log.CreatedAt = time.Now().UTC()
	return log
}

func NewAmendLog(seqID uint64, marketID string, orderID string, userID uint64, side common.Side, price, size udecimal.Decimal, oldPrice udecimal.Decimal, oldSize udecimal.Decimal, orderType common.OrderType, timestamp int64) *OrderBookLog {
	log := acquireBookLog()
	log.SeqID = seqID
	log.Type = protocol.LogTypeAmend
	log.MarketID = marketID
	log.Side = side
	log.Price = price
	log.Size = size
	log.OldPrice = oldPrice
	log.OldSize = oldSize
	log.OrderID = orderID
	log.UserID = userID
	log.OrderType = orderType
	log.Timestamp = timestamp
	log.CreatedAt = time.Now().UTC()
	return log
}

func NewRejectLog(seqID uint64, marketID string, orderID string, userID uint64, reason protocol.RejectReason, timestamp int64) *OrderBookLog {
	log := acquireBookLog()
	log.SeqID = seqID
	log.Type = protocol.LogTypeReject
	log.MarketID = marketID
	log.OrderID = orderID
	log.UserID = userID
	log.RejectReason = reason
	log.Timestamp = timestamp
	log.CreatedAt = time.Now().UTC()
	return log
}
