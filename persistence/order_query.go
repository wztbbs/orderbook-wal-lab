package persistence

import (
	"database/sql"
	"errors"
	"strings"
)

// OrderRow is one row of the orders table: the current snapshot of an order.
type OrderRow struct {
	OrderID      string `json:"order_id"`
	UserID       uint64 `json:"user_id"`
	Symbol       string `json:"symbol"`
	Side         int8   `json:"side"`
	OrderType    string `json:"order_type"`
	Price        string `json:"price"`
	Qty          string `json:"qty"`
	FilledQty    string `json:"filled_qty"`
	RemainingQty string `json:"remaining_qty"`
	Status       string `json:"status"`
	CreatedAt    int64  `json:"created_at"` // Unix nano
	UpdatedAt    int64  `json:"updated_at"` // Unix nano
}

// EventRow is one row of order_events: a single state-transition event.
type EventRow struct {
	ID           int64  `json:"id"`
	SeqID        uint64 `json:"seq_id"`
	Ts           int64  `json:"ts"` // Unix nano
	Symbol       string `json:"symbol"`
	OrderID      string `json:"order_id"`
	UserID       uint64 `json:"user_id"`
	EventType    string `json:"event_type"` // new / match / cancel / amend / reject
	Side         int8   `json:"side"`
	OrderType    string `json:"order_type"`
	Price        string `json:"price"`
	Qty          string `json:"qty"`
	Reason       string `json:"reason"` // RejectReason, only set for reject events
	TradeID      uint64 `json:"trade_id"`
	MakerOrderID string `json:"maker_order_id"`
	MakerUserID  uint64 `json:"maker_user_id"`
}

// TradeRow is one fill, derived from a match event.
type TradeRow struct {
	TradeID      uint64 `json:"trade_id"`
	Ts           int64  `json:"ts"` // Unix nano
	Symbol       string `json:"symbol"`
	Price        string `json:"price"`
	Qty          string `json:"qty"`
	OrderID      string `json:"order_id"` // The order this row was queried for
	Role         string `json:"role"`     // taker / maker
	TakerOrderID string `json:"taker_order_id"`
	MakerOrderID string `json:"maker_order_id"`
}

// OrderFilter is the filter for FindOrders. Zero values mean "not filtered".
type OrderFilter struct {
	UserID    uint64
	Symbol    string
	TimeStart int64 // Unix nano, inclusive
	TimeEnd   int64 // Unix nano, inclusive
	Status    string
}

const orderColumns = `order_id, user_id, symbol, side, order_type, price, qty, filled_qty, remaining_qty, status, created_at, updated_at`

// FindOrders locates orders by user / symbol / creation-time range / status.
// Typical use: "我下午3点的订单" -> user_id + time range -> order_id list.
func (s *OrderStore) FindOrders(f OrderFilter) ([]OrderRow, error) {
	var (
		conds []string
		args  []any
	)
	if f.UserID != 0 {
		conds = append(conds, "user_id = ?")
		args = append(args, f.UserID)
	}
	if f.Symbol != "" {
		conds = append(conds, "symbol = ?")
		args = append(args, f.Symbol)
	}
	if f.TimeStart != 0 {
		conds = append(conds, "created_at >= ?")
		args = append(args, f.TimeStart)
	}
	if f.TimeEnd != 0 {
		conds = append(conds, "created_at <= ?")
		args = append(args, f.TimeEnd)
	}
	if f.Status != "" {
		conds = append(conds, "status = ?")
		args = append(args, f.Status)
	}

	query := "SELECT " + orderColumns + " FROM orders"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY created_at"

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOrders(rows)
}

// GetOrder returns the current snapshot of one order.
func (s *OrderStore) GetOrder(orderID string) (*OrderRow, error) {
	rows, err := s.db.Query("SELECT "+orderColumns+" FROM orders WHERE order_id = ?", orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	orders, err := scanOrders(rows)
	if err != nil {
		return nil, err
	}
	if len(orders) == 0 {
		return nil, errors.New("order not found: " + orderID)
	}
	return &orders[0], nil
}

// GetUserOpenOrders returns orders still resting on the book (status OPEN or PARTIAL).
func (s *OrderStore) GetUserOpenOrders(userID uint64, symbol string) ([]OrderRow, error) {
	query := "SELECT " + orderColumns + " FROM orders WHERE user_id = ? AND status IN (?, ?)"
	args := []any{userID, OrderStatusOpen, OrderStatusPartial}
	if symbol != "" {
		query += " AND symbol = ?"
		args = append(args, symbol)
	}
	query += " ORDER BY created_at"

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOrders(rows)
}

const eventColumns = `id, seq_id, ts, symbol, order_id, user_id, event_type, side, order_type, price, qty, reason, trade_id, maker_order_id, maker_user_id`

// GetOrderEvents returns the full state-transition timeline of one order.
// Match events are stored once with the taker as order_id, so maker-side
// fills are included here via the maker_order_id column.
func (s *OrderStore) GetOrderEvents(orderID string) ([]EventRow, error) {
	rows, err := s.db.Query(
		"SELECT "+eventColumns+" FROM order_events WHERE order_id = ? OR maker_order_id = ? ORDER BY id",
		orderID, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEvents(rows)
}

// GetOrderTrades returns all fills of one order, as taker or maker.
func (s *OrderStore) GetOrderTrades(orderID string) ([]TradeRow, error) {
	rows, err := s.db.Query(
		`SELECT trade_id, ts, symbol, price, qty, order_id, maker_order_id
		 FROM order_events
		 WHERE event_type = ? AND (order_id = ? OR maker_order_id = ?)
		 ORDER BY id`, EventTypeMatch, orderID, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var trades []TradeRow
	for rows.Next() {
		var t TradeRow
		if err := rows.Scan(&t.TradeID, &t.Ts, &t.Symbol, &t.Price, &t.Qty, &t.TakerOrderID, &t.MakerOrderID); err != nil {
			return nil, err
		}
		t.OrderID = orderID
		if t.TakerOrderID == orderID {
			t.Role = "taker"
		} else {
			t.Role = "maker"
		}
		trades = append(trades, t)
	}
	return trades, rows.Err()
}

// GetMarketTrades returns all fills of a symbol within a time range,
// used to check whether a limit price was ever touched.
func (s *OrderStore) GetMarketTrades(symbol string, timeStart, timeEnd int64) ([]TradeRow, error) {
	rows, err := s.db.Query(
		`SELECT trade_id, ts, symbol, price, qty, order_id, maker_order_id
		 FROM order_events
		 WHERE event_type = ? AND symbol = ? AND ts >= ? AND ts <= ?
		 ORDER BY ts`, EventTypeMatch, symbol, timeStart, timeEnd)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var trades []TradeRow
	for rows.Next() {
		var t TradeRow
		if err := rows.Scan(&t.TradeID, &t.Ts, &t.Symbol, &t.Price, &t.Qty, &t.TakerOrderID, &t.MakerOrderID); err != nil {
			return nil, err
		}
		trades = append(trades, t)
	}
	return trades, rows.Err()
}

func scanOrders(rows *sql.Rows) ([]OrderRow, error) {
	var orders []OrderRow
	for rows.Next() {
		var o OrderRow
		if err := rows.Scan(
			&o.OrderID, &o.UserID, &o.Symbol, &o.Side, &o.OrderType,
			&o.Price, &o.Qty, &o.FilledQty, &o.RemainingQty, &o.Status,
			&o.CreatedAt, &o.UpdatedAt,
		); err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

func scanEvents(rows *sql.Rows) ([]EventRow, error) {
	var events []EventRow
	for rows.Next() {
		var e EventRow
		if err := rows.Scan(
			&e.ID, &e.SeqID, &e.Ts, &e.Symbol, &e.OrderID, &e.UserID, &e.EventType,
			&e.Side, &e.OrderType, &e.Price, &e.Qty, &e.Reason,
			&e.TradeID, &e.MakerOrderID, &e.MakerUserID,
		); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}
