package persistence

import (
	"database/sql"
	"sync"

	_ "github.com/mattn/go-sqlite3"
	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
)

// Order status values projected from the event stream.
const (
	OrderStatusOpen     = "OPEN"
	OrderStatusPartial  = "PARTIAL"
	OrderStatusFilled   = "FILLED"
	OrderStatusCanceled = "CANCELED"
	OrderStatusRejected = "REJECTED"
)

// Event types stored in order_events, mapped from protocol.LogType.
const (
	EventTypeNew    = "new"
	EventTypeMatch  = "match"
	EventTypeCancel = "cancel"
	EventTypeAmend  = "amend"
	EventTypeReject = "reject"
)

const orderStoreSchema = `
CREATE TABLE IF NOT EXISTS orders (
    order_id      TEXT PRIMARY KEY,
    user_id       INTEGER NOT NULL,
    symbol        TEXT NOT NULL,
    side          INTEGER NOT NULL,
    order_type    TEXT NOT NULL DEFAULT '',
    price         TEXT NOT NULL DEFAULT '',
    qty           TEXT NOT NULL DEFAULT '0',
    filled_qty    TEXT NOT NULL DEFAULT '0',
    remaining_qty TEXT NOT NULL DEFAULT '0',
    status        TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_orders_user_status ON orders(user_id, status);
CREATE INDEX IF NOT EXISTS idx_orders_symbol_ts ON orders(symbol, created_at);

CREATE TABLE IF NOT EXISTS order_events (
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
    maker_user_id  INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_events_order ON order_events(order_id, id);
CREATE INDEX IF NOT EXISTS idx_events_maker ON order_events(maker_order_id);
CREATE INDEX IF NOT EXISTS idx_events_symbol_ts ON order_events(symbol, ts);
`

// orderState is the in-memory projection state for one order.
// Decimals are kept as values to avoid re-parsing on every event.
type orderState struct {
	price     udecimal.Decimal
	qty       udecimal.Decimal
	filled    udecimal.Decimal
	remaining udecimal.Decimal
	status    string
	opened    bool // whether the order ever entered the book (had an open event)
}

// OrderStore persists order events and the derived order snapshot into SQLite.
// It implements orderlog.PublishLog: logs are processed synchronously inside
// Publish, which satisfies the pool-recycling contract of the caller.
type OrderStore struct {
	db     *sql.DB
	mu     sync.Mutex
	states map[string]*orderState
}

// NewOrderStore opens (or creates) the SQLite database at path, ensures the
// schema exists, and preloads the projection state from the orders table.
func NewOrderStore(path string) (*OrderStore, error) {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	// SQLite allows only one writer; a single connection avoids SQLITE_BUSY.
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(orderStoreSchema); err != nil {
		db.Close()
		return nil, err
	}

	s := &OrderStore{db: db, states: make(map[string]*orderState)}
	if err := s.preload(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the underlying database.
func (s *OrderStore) Close() error {
	return s.db.Close()
}

// preload rebuilds the in-memory projection state from the orders table,
// so restarts on an existing database keep updating orders correctly.
func (s *OrderStore) preload() error {
	rows, err := s.db.Query(`SELECT order_id, price, qty, filled_qty, remaining_qty, status FROM orders`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id                         string
			price, qty, filled, remain string
			status                     string
		)
		if err := rows.Scan(&id, &price, &qty, &filled, &remain, &status); err != nil {
			return err
		}
		st := &orderState{status: status}
		st.price, _ = udecimal.Parse(price)
		st.qty, _ = udecimal.Parse(qty)
		st.filled, _ = udecimal.Parse(filled)
		st.remaining, _ = udecimal.Parse(remain)
		s.states[id] = st
	}
	return rows.Err()
}

// Publish processes a batch of order book logs synchronously:
// every log is appended to order_events and folded into the orders projection.
func (s *OrderStore) Publish(logs []*orderlog.OrderBookLog) {
	if len(logs) == 0 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		common.Logger.Error("order store begin tx failed", "err", err)
		return
	}
	for _, l := range logs {
		if err := s.applyLog(tx, l); err != nil {
			common.Logger.Error("order store apply log failed", "err", err, "order_id", l.OrderID, "type", l.Type)
			tx.Rollback()
			return
		}
	}
	if err := tx.Commit(); err != nil {
		common.Logger.Error("order store commit failed", "err", err)
	}
}

// applyLog inserts the raw event and updates the order projection.
func (s *OrderStore) applyLog(tx *sql.Tx, l *orderlog.OrderBookLog) error {
	eventType := eventTypeOf(l.Type)
	_, err := tx.Exec(
		`INSERT INTO order_events
		 (seq_id, ts, symbol, order_id, user_id, event_type, side, order_type, price, qty, reason, trade_id, maker_order_id, maker_user_id)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		l.SeqID, l.Timestamp, l.MarketID, l.OrderID, l.UserID, eventType,
		int8(l.Side), string(l.OrderType), decString(l.Price), decString(l.Size),
		string(l.RejectReason), l.TradeID, l.MakerOrderID, l.MakerUserID,
	)
	if err != nil {
		return err
	}

	switch l.Type {
	case protocol.LogTypeOpen:
		st := s.stateOf(l.OrderID)
		st.opened = true
		st.remaining = l.Size
		st.qty = st.filled.Add(l.Size)
		st.price = l.Price
		if st.filled.IsZero() {
			st.status = OrderStatusOpen
		} else {
			st.status = OrderStatusPartial
		}
		return s.upsertOrder(tx, l, st)

	case protocol.LogTypeMatch:
		// A match fills both the taker (OrderID) and the maker (MakerOrderID).
		if err := s.applyFill(tx, l, l.OrderID, l.UserID); err != nil {
			return err
		}
		return s.applyFill(tx, l, l.MakerOrderID, l.MakerUserID)

	case protocol.LogTypeAmend:
		st := s.stateOf(l.OrderID)
		st.price = l.Price
		st.remaining = l.Size
		st.qty = st.filled.Add(l.Size)
		return s.upsertOrder(tx, l, st)

	case protocol.LogTypeCancel:
		st := s.stateOf(l.OrderID)
		st.remaining = udecimal.Decimal{}
		st.status = OrderStatusCanceled
		return s.upsertOrder(tx, l, st)

	case protocol.LogTypeReject:
		st := s.stateOf(l.OrderID)
		if st.opened {
			// A resting order ends via cancel, never via reject. Rejects that
			// reference it (e.g. duplicate_order_id) are command errors and
			// must not clobber its lifecycle state. The event row is already
			// stored above, so the timeline stays complete.
			return nil
		}
		// IOC/FOK/market orders have no open event; the reject carries the
		// unmatched remainder, so the total qty is filled + remaining.
		st.qty = st.filled.Add(l.Size)
		st.price = l.Price
		st.remaining = udecimal.Decimal{}
		st.status = OrderStatusRejected
		return s.upsertOrder(tx, l, st)
	}
	return nil
}

// applyFill folds one fill (size = l.Size at l.Price) into the given order's projection.
func (s *OrderStore) applyFill(tx *sql.Tx, l *orderlog.OrderBookLog, orderID string, userID uint64) error {
	if orderID == "" {
		return nil
	}
	st := s.stateOf(orderID)
	st.filled = st.filled.Add(l.Size)
	st.price = l.Price
	if st.remaining.GreaterThan(l.Size) || st.remaining.Equal(l.Size) {
		st.remaining = st.remaining.Sub(l.Size)
	} else {
		st.remaining = udecimal.Decimal{}
	}
	if st.remaining.IsZero() {
		st.status = OrderStatusFilled
	} else {
		st.status = OrderStatusPartial
	}
	st.qty = st.filled.Add(st.remaining)

	// Taker orders (IOC/FOK/market) may have no open event; insert with
	// whatever identity the match log carries.
	return s.upsertOrderFor(tx, l, orderID, userID, st)
}

// stateOf returns the projection state for orderID, creating an empty one if absent.
func (s *OrderStore) stateOf(orderID string) *orderState {
	st, ok := s.states[orderID]
	if !ok {
		st = &orderState{status: OrderStatusOpen}
		s.states[orderID] = st
	}
	return st
}

// upsertOrder writes the projection for the order identified by l.OrderID / l.UserID.
func (s *OrderStore) upsertOrder(tx *sql.Tx, l *orderlog.OrderBookLog, st *orderState) error {
	return s.upsertOrderFor(tx, l, l.OrderID, l.UserID, st)
}

func (s *OrderStore) upsertOrderFor(tx *sql.Tx, l *orderlog.OrderBookLog, orderID string, userID uint64, st *orderState) error {
	_, err := tx.Exec(
		`INSERT INTO orders (order_id, user_id, symbol, side, order_type, price, qty, filled_qty, remaining_qty, status, created_at, updated_at)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
		 ON CONFLICT(order_id) DO UPDATE SET
		   price = excluded.price,
		   qty = excluded.qty,
		   filled_qty = excluded.filled_qty,
		   remaining_qty = excluded.remaining_qty,
		   status = excluded.status,
		   updated_at = excluded.updated_at`,
		orderID, userID, l.MarketID, int8(l.Side), string(l.OrderType),
		decString(st.price), decString(st.qty), decString(st.filled), decString(st.remaining),
		st.status, l.Timestamp, l.Timestamp,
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
