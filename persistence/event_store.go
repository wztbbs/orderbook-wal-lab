package persistence

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
)

// Event types stored in order_book_events, mapped from protocol.LogType.
const (
	EventTypeNew    = "new"
	EventTypeMatch  = "match"
	EventTypeCancel = "cancel"
	EventTypeAmend  = "amend"
	EventTypeReject = "reject"
)

const (
	// maxEventBatch 写盘协程单事务最多合并的事件数
	maxEventBatch = 1000
	// maxEventFlushDelay 攒批等待上限：批次首条事件到达后，最多再等多久就落库
	maxEventFlushDelay = 2 * time.Millisecond
	// eventQueueBuffer Publish 与写盘协程之间的缓冲（以发布批次为单位）
	eventQueueBuffer = 4096
)

// order_book_events 是订单簿域的事件日志：撮合引擎产出的事件（事实源），
// 下游（订单、账户等）各自消费并维护自己的投影——投影可丢弃、可从事件重建，
// 因此这里不再保存任何"当前状态"表。
//
// 行的顺序依据是 (symbol, seq_id)：seq_id 在簿的单线程消费协程里分配、严格递增，
// 哈希链（prev_hash 绑定）是第二重保证。自增 id 只反映插入顺序，不作顺序依据。
const eventStoreSchema = `
CREATE TABLE IF NOT EXISTS order_book_events (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    seq_id         INTEGER NOT NULL,
    ts             INTEGER NOT NULL,
    symbol         TEXT NOT NULL,
    order_id       TEXT NOT NULL,
    user_id        INTEGER NOT NULL,
    event_type     TEXT NOT NULL,
    side           INTEGER NOT NULL DEFAULT 0,
    order_type     TEXT NOT NULL DEFAULT '',
    price          TEXT NOT NULL DEFAULT '',
    qty            TEXT NOT NULL DEFAULT '',
    reason         TEXT NOT NULL DEFAULT '',
    trade_id       INTEGER NOT NULL DEFAULT 0,
    maker_order_id TEXT NOT NULL DEFAULT '',
    maker_user_id  INTEGER NOT NULL DEFAULT 0,
    hash           INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_events_order ON order_book_events(order_id, id);
CREATE INDEX IF NOT EXISTS idx_events_maker ON order_book_events(maker_order_id);
CREATE INDEX IF NOT EXISTS idx_events_symbol_ts ON order_book_events(symbol, ts);
-- Idempotency key: seq_id is a per-market strictly increasing event sequence,
-- so (symbol, seq_id) uniquely identifies an event. Replayed events re-published
-- during recovery hit this constraint and are deduplicated instead of double-applied.
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_symbol_seq ON order_book_events(symbol, seq_id);
`

// migrateLegacy 处理旧库：orders 投影表已废弃（DROP），order_events 更名为
// order_book_events；随后补齐 hash 列与幂等唯一索引。
func migrateLegacy(db *sql.DB) error {
	// orders 表只是事件流的读模型投影，已随查询接口一起删除。
	if _, err := db.Exec(`DROP TABLE IF EXISTS orders`); err != nil {
		return err
	}

	// 旧表 rename（schema 尚未执行，此时 order_book_events 还不存在）
	var name string
	err := db.QueryRow(`SELECT name FROM sqlite_master WHERE type='table' AND name='order_events'`).Scan(&name)
	switch {
	case err == nil:
		if _, err := db.Exec(`ALTER TABLE order_events RENAME TO order_book_events`); err != nil {
			return err
		}
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}
	return nil
}

// migrateOrderBookEvents applies incremental schema changes to databases created
// before the hash/unique-key columns existed. New databases already have the
// full schema; the ALTER is a no-op error ("duplicate column name") there.
func migrateOrderBookEvents(db *sql.DB) error {
	if _, err := db.Exec(`ALTER TABLE order_book_events ADD COLUMN hash INTEGER NOT NULL DEFAULT 0`); err != nil {
		if !strings.Contains(err.Error(), "duplicate column name") {
			return err
		}
	}
	// Fails loudly if a legacy DB contains duplicate (symbol, seq_id) rows:
	// idempotency cannot be guaranteed on top of already-duplicated data.
	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_events_symbol_seq ON order_book_events(symbol, seq_id)`); err != nil {
		return err
	}
	return nil
}

// eventRecord 是 OrderBookLog 字段的独立拷贝。池化的 log 在 Publish 返回后
// 即被回收，异步写盘只能持有这份拷贝——发布边界的拷贝同时就是"内部事件 →
// 存储记录"的翻译层。
type eventRecord struct {
	seqID        uint64
	ts           int64
	symbol       string
	orderID      string
	userID       uint64
	eventType    string
	side         int8
	orderType    string
	price        string
	qty          string
	reason       string
	tradeID      uint64
	makerOrderID string
	makerUserID  uint64
	hash         int64 // int64: sqlite3 driver rejects uint64 with high bit set
}

func recordOf(l *orderlog.OrderBookLog) *eventRecord {
	return &eventRecord{
		seqID:        l.SeqID,
		ts:           l.Timestamp,
		symbol:       l.MarketID,
		orderID:      l.OrderID,
		userID:       l.UserID,
		eventType:    eventTypeOf(l.Type),
		side:         int8(l.Side),
		orderType:    string(l.OrderType),
		price:        decString(l.Price),
		qty:          decString(l.Size),
		reason:       string(l.RejectReason),
		tradeID:      l.TradeID,
		makerOrderID: l.MakerOrderID,
		makerUserID:  l.MakerUserID,
		hash:         int64(l.Hash),
	}
}

// writeItem 是写盘队列的一个元素：一批事件，或一个 flush 屏障（ack != nil）。
type writeItem struct {
	recs []*eventRecord
	ack  chan struct{}
}

// EventStore persists the order book's event journal into SQLite.
//
// It implements orderlog.PublishLog asynchronously: Publish copies each log
// into a detached record (the pooled logs are recycled on return) and hands
// the batch to a dedicated writer goroutine over a channel; the writer
// group-commits batches (maxEventBatch rows or maxEventFlushDelay, whichever
// comes first). Matching's hot path therefore pays only a copy + channel send.
//
// Async durability is safe here because events are a derived stream: anything
// lost in a crash is regenerated by WAL replay, and the (symbol, seq_id)
// unique key deduplicates the overlap. On a key conflict the stored hash is
// compared against the incoming event's chain hash — a mismatch means the
// replayed event stream diverged from the original run (see MismatchCount).
type EventStore struct {
	db      *sql.DB
	queue   chan writeItem
	stop    chan struct{}
	stopped atomic.Bool
	wg      sync.WaitGroup

	mismatches atomic.Int64
}

// NewEventStore opens (or creates) the SQLite database at path and ensures the
// event journal schema exists (migrating legacy databases in place).
func NewEventStore(path string) (*EventStore, error) {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	// SQLite allows only one writer; a single connection avoids SQLITE_BUSY.
	db.SetMaxOpenConns(1)

	if err := migrateLegacy(db); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.Exec(eventStoreSchema); err != nil {
		db.Close()
		return nil, err
	}
	if err := migrateOrderBookEvents(db); err != nil {
		db.Close()
		return nil, err
	}

	s := &EventStore{
		db:    db,
		queue: make(chan writeItem, eventQueueBuffer),
		stop:  make(chan struct{}),
	}
	s.wg.Add(1)
	go s.writerLoop()
	return s, nil
}

// MismatchCount returns how many events conflicted on (symbol, seq_id) with a
// different chain hash — i.e. replay output diverged from the stored original.
func (s *EventStore) MismatchCount() int64 {
	return s.mismatches.Load()
}

// LastEventHash returns the chain hash of the newest stored event for a
// market (0 if the market has no events). Recovery compares this against the
// re-rolled chain head to verify replay output equals the original run.
// Call Flush first if you need events published so far to be visible.
func (s *EventStore) LastEventHash(marketID string) (uint64, error) {
	var h int64
	err := s.db.QueryRow(
		`SELECT hash FROM order_book_events WHERE symbol = ? ORDER BY seq_id DESC LIMIT 1`, marketID,
	).Scan(&h)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return uint64(h), err
}

// Flush blocks until every event enqueued so far has been written to the
// journal. Used by recovery (before chain-head verification) and tests.
func (s *EventStore) Flush() error {
	if s.stopped.Load() {
		return errors.New("event store closed")
	}
	// 屏障：flush 项排在它之前入队的事件之后，写盘协程处理到它时，
	// 此前所有事件都已落库。
	ack := make(chan struct{})
	select {
	case <-s.stop:
		return errors.New("event store closed")
	case s.queue <- writeItem{ack: ack}:
		<-ack
		return nil
	}
}

// Close drains the queue, writes out everything pending, and closes the db.
func (s *EventStore) Close() error {
	if s.stopped.CompareAndSwap(false, true) {
		close(s.stop)
	}
	s.wg.Wait()
	return s.db.Close()
}

// Publish copies the batch and enqueues it for the writer goroutine.
// The pooled logs must not be touched after Publish returns — we never retain
// them. Ordering is preserved: per market there is a single producer (the
// book's consumer goroutine) and channels are FIFO.
func (s *EventStore) Publish(logs []*orderlog.OrderBookLog) {
	if len(logs) == 0 {
		return
	}
	recs := make([]*eventRecord, 0, len(logs))
	for _, l := range logs {
		recs = append(recs, recordOf(l))
	}
	select {
	case s.queue <- writeItem{recs: recs}:
	case <-s.stop:
		common.Logger.Error("event store closed, dropping events", "count", len(recs))
	}
}

// writerLoop drains the queue and group-commits batches in one transaction.
func (s *EventStore) writerLoop() {
	defer s.wg.Done()

	var pending []*eventRecord
	var flushAcks []chan struct{}

	flush := func() {
		if len(pending) > 0 {
			s.writeBatch(pending)
			pending = pending[:0]
		}
		for _, ack := range flushAcks {
			close(ack)
		}
		flushAcks = flushAcks[:0]
	}

	// drain 排空 channel 中已入队的全部内容（用于 Close 前收尾）。
	drain := func() {
		for {
			select {
			case item := <-s.queue:
				pending = append(pending, item.recs...)
				if item.ack != nil {
					flushAcks = append(flushAcks, item.ack)
				}
			default:
				flush()
				return
			}
		}
	}

	for {
		select {
		case <-s.stop:
			drain()
			return
		case item := <-s.queue:
			if item.ack != nil {
				flushAcks = append(flushAcks, item.ack)
				flush()
				continue
			}
			pending = append(pending, item.recs...)

			// 攒批：继续收取已到达的批次，直到满 maxEventBatch 条或超时
			timer := time.NewTimer(maxEventFlushDelay)
		gather:
			for len(pending) < maxEventBatch {
				select {
				case i2 := <-s.queue:
					pending = append(pending, i2.recs...)
					if i2.ack != nil {
						flushAcks = append(flushAcks, i2.ack)
					}
				case <-timer.C:
					break gather
				case <-s.stop:
					timer.Stop()
					drain()
					return
				}
			}
			timer.Stop()
			flush()
		}
	}
}

// writeBatch appends one batch of events in a single transaction.
func (s *EventStore) writeBatch(recs []*eventRecord) {
	tx, err := s.db.Begin()
	if err != nil {
		common.Logger.Error("event store begin tx failed", "err", err)
		return
	}
	for _, r := range recs {
		if err := s.applyRecord(tx, r); err != nil {
			common.Logger.Error("event store apply failed", "err", err, "order_id", r.orderID, "type", r.eventType)
			tx.Rollback()
			return
		}
	}
	if err := tx.Commit(); err != nil {
		common.Logger.Error("event store commit failed", "err", err)
	}
}

// applyRecord appends one event to the journal.
// Idempotency gate: if (symbol, seq_id) already exists, the event is a replayed
// duplicate — its chain hash is compared with the stored one (mismatch = replay
// divergence) and the row is NOT inserted again.
func (s *EventStore) applyRecord(tx *sql.Tx, r *eventRecord) error {
	var storedHash int64
	err := tx.QueryRow(
		`SELECT hash FROM order_book_events WHERE symbol = ? AND seq_id = ?`, r.symbol, r.seqID,
	).Scan(&storedHash)
	switch {
	case err == nil:
		if storedHash != r.hash {
			s.mismatches.Add(1)
			return fmt.Errorf("event hash mismatch on %s seq %d: stored %d, incoming %d",
				r.symbol, r.seqID, storedHash, r.hash)
		}
		return nil // duplicate replay: already stored
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}

	_, err = tx.Exec(
		`INSERT INTO order_book_events
		 (seq_id, ts, symbol, order_id, user_id, event_type, side, order_type, price, qty, reason, trade_id, maker_order_id, maker_user_id, hash)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		r.seqID, r.ts, r.symbol, r.orderID, r.userID, r.eventType,
		r.side, r.orderType, r.price, r.qty,
		r.reason, r.tradeID, r.makerOrderID, r.makerUserID, r.hash,
	)
	return err
}

// eventTypeOf maps the engine log type to the stored event type.
func eventTypeOf(t protocol.LogType) string {
	switch t {
	case protocol.LogTypeOpen:
		return EventTypeNew
	case protocol.LogTypeMatch:
		return EventTypeMatch
	case protocol.LogTypeCancel:
		return EventTypeCancel
	case protocol.LogTypeAmend:
		return EventTypeAmend
	case protocol.LogTypeReject:
		return EventTypeReject
	}
	return string(t)
}

// decString renders a decimal for storage; the zero value is stored as "0".
func decString(d udecimal.Decimal) string {
	if d.IsZero() {
		return "0"
	}
	return d.String()
}
