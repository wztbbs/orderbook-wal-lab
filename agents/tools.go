package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"orderbook-wal-lab/persistence"
)

// maxToolRows caps the rows a single tool call returns, to bound context size.
const maxToolRows = 50

// Tool is one callable capability exposed to the LLM.
type Tool struct {
	Name        string
	Description string // includes the args documentation, shown in the prompt
	Run         func(ctx context.Context, args json.RawMessage) (string, error)
}

// orderTools builds the six query tools backed by the order store.
func orderTools(store *persistence.OrderStore) []Tool {
	return []Tool{
		{
			Name: "find_orders",
			Description: `模糊定位订单。args: {"user_id": uint64, "symbol": string可选, "time_start": 时间可选, "time_end": 时间可选, "status": string可选}
用于把"我下午3点的订单"这类描述定位成 order_id 列表。时间格式: "2006-01-02 15:04" 或 RFC3339。status: OPEN/PARTIAL/FILLED/CANCELED/REJECTED`,
			Run: func(ctx context.Context, args json.RawMessage) (string, error) {
				var a struct {
					UserID    uint64 `json:"user_id"`
					Symbol    string `json:"symbol"`
					TimeStart string `json:"time_start"`
					TimeEnd   string `json:"time_end"`
					Status    string `json:"status"`
				}
				if err := json.Unmarshal(args, &a); err != nil {
					return "", err
				}
				start, err := parseTimeArg(a.TimeStart, 0)
				if err != nil {
					return "", err
				}
				end, err := parseTimeArg(a.TimeEnd, math.MaxInt64)
				if err != nil {
					return "", err
				}
				rows, err := store.FindOrders(persistence.OrderFilter{
					UserID:    a.UserID,
					Symbol:    a.Symbol,
					TimeStart: start,
					TimeEnd:   end,
					Status:    a.Status,
				})
				if err != nil {
					return "", err
				}
				return toJSON(rows)
			},
		},
		{
			Name: "get_order",
			Description: `查询订单当前快照。args: {"order_id": string}
返回 qty(总量)、filled_qty(已成交)、remaining_qty(剩余)、status 等。`,
			Run: func(ctx context.Context, args json.RawMessage) (string, error) {
				var a struct {
					OrderID string `json:"order_id"`
				}
				if err := json.Unmarshal(args, &a); err != nil {
					return "", err
				}
				row, err := store.GetOrder(a.OrderID)
				if err != nil {
					return "", err
				}
				return toJSON(row)
			},
		},
		{
			Name: "get_order_events",
			Description: `查询订单状态流转时间线（归因的核心）。args: {"order_id": string}
event_type: new/match/cancel/amend/reject。reject 事件的 reason 字段说明被拒原因。`,
			Run: func(ctx context.Context, args json.RawMessage) (string, error) {
				var a struct {
					OrderID string `json:"order_id"`
				}
				if err := json.Unmarshal(args, &a); err != nil {
					return "", err
				}
				rows, err := store.GetOrderEvents(a.OrderID)
				if err != nil {
					return "", err
				}
				return toJSON(rows)
			},
		},
		{
			Name: "get_order_trades",
			Description: `查询订单的成交明细。args: {"order_id": string}
role 表示该订单在成交中是 taker 还是 maker。`,
			Run: func(ctx context.Context, args json.RawMessage) (string, error) {
				var a struct {
					OrderID string `json:"order_id"`
				}
				if err := json.Unmarshal(args, &a); err != nil {
					return "", err
				}
				rows, err := store.GetOrderTrades(a.OrderID)
				if err != nil {
					return "", err
				}
				return toJSON(rows)
			},
		},
		{
			Name:        "get_market_trades",
			Description: `查询某交易对在一段时间内的全部成交，用于判断限价单的价格是否曾被触及。args: {"symbol": string, "time_start": 时间可选, "time_end": 时间可选}`,
			Run: func(ctx context.Context, args json.RawMessage) (string, error) {
				var a struct {
					Symbol    string `json:"symbol"`
					TimeStart string `json:"time_start"`
					TimeEnd   string `json:"time_end"`
				}
				if err := json.Unmarshal(args, &a); err != nil {
					return "", err
				}
				if a.Symbol == "" {
					return "", fmt.Errorf("symbol is required")
				}
				start, err := parseTimeArg(a.TimeStart, 0)
				if err != nil {
					return "", err
				}
				end, err := parseTimeArg(a.TimeEnd, math.MaxInt64)
				if err != nil {
					return "", err
				}
				rows, err := store.GetMarketTrades(a.Symbol, start, end)
				if err != nil {
					return "", err
				}
				return toJSON(rows)
			},
		},
		{
			Name:        "get_user_open_orders",
			Description: `查询用户仍挂在订单簿上的订单（剩余量未成交也未撤销）。args: {"user_id": uint64, "symbol": string可选}`,
			Run: func(ctx context.Context, args json.RawMessage) (string, error) {
				var a struct {
					UserID uint64 `json:"user_id"`
					Symbol string `json:"symbol"`
				}
				if err := json.Unmarshal(args, &a); err != nil {
					return "", err
				}
				rows, err := store.GetUserOpenOrders(a.UserID, a.Symbol)
				if err != nil {
					return "", err
				}
				return toJSON(rows)
			},
		},
	}
}

// parseTimeArg parses a human time string into Unix nano; empty s yields def.
// Accepts "2006-01-02 15:04:05", "2006-01-02 15:04" (local time) or RFC3339.
func parseTimeArg(s string, def int64) (int64, error) {
	if s == "" {
		return def, nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02 15:04", time.RFC3339} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t.UnixNano(), nil
		}
	}
	return 0, fmt.Errorf("cannot parse time %q, use \"2006-01-02 15:04\" or RFC3339", s)
}

// toJSON marshals a tool result, truncating large result sets.
func toJSON(v any) (string, error) {
	truncated := false
	switch rows := v.(type) {
	case []persistence.OrderRow:
		if len(rows) > maxToolRows {
			v, truncated = rows[:maxToolRows], true
		}
	case []persistence.EventRow:
		if len(rows) > maxToolRows {
			v, truncated = rows[:maxToolRows], true
		}
	case []persistence.TradeRow:
		if len(rows) > maxToolRows {
			v, truncated = rows[:maxToolRows], true
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	if truncated {
		return fmt.Sprintf("%s\n(结果过多，仅返回前 %d 条)", b, maxToolRows), nil
	}
	return string(b), nil
}
