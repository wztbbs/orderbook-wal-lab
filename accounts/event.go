package accounts

import (
	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
)

// EventKind 账户域事件的类型。
type EventKind string

const (
	KindOrderOpen   EventKind = "order_open"   // 订单挂簿（冻结已在网关完成，无需动作）
	KindTrade       EventKind = "trade"        // 成交（结算，TCC Confirm）
	KindOrderCancel EventKind = "order_cancel" // 撤单（解冻剩余冻结，TCC Cancel）
	KindOrderAmend  EventKind = "order_amend"  // 改单（按新条款重定标冻结）
	KindOrderReject EventKind = "order_reject" // 拒单（解冻剩余冻结，仅带订单条款的拒单）
)

// Event 是账户域的输入契约（集成事件）：由订单簿域的 OrderBookLog 在发布
// 边界翻译而来，账户侧只依赖本结构，不依赖撮合引擎的内部表示。
//
// SeqID / PrevHash / Hash 原样继承订单簿的每市场事件序号与哈希链，
// 消费端继续用它们做幂等去重、缺口检测与断链校验。
type Event struct {
	SeqID        uint64
	Kind         EventKind
	MarketID     string
	OrderID      string
	UserID       uint64
	Side         common.Side
	OrderType    common.OrderType
	Price        udecimal.Decimal
	Size         udecimal.Decimal
	MakerOrderID string
	MakerUserID  uint64
	RejectReason protocol.RejectReason
	Timestamp    int64

	PrevHash uint64
	Hash     uint64
}

// eventFromLog 把订单簿事件翻译为账户域事件（内部事件 → 集成事件）。
// 翻译同时完成拷贝：上游的 log 是池化对象，发布返回后即被回收。
func eventFromLog(l *orderlog.OrderBookLog) Event {
	return Event{
		SeqID:        l.SeqID,
		Kind:         eventKindOf(l.Type),
		MarketID:     l.MarketID,
		OrderID:      l.OrderID,
		UserID:       l.UserID,
		Side:         l.Side,
		OrderType:    l.OrderType,
		Price:        l.Price,
		Size:         l.Size,
		MakerOrderID: l.MakerOrderID,
		MakerUserID:  l.MakerUserID,
		RejectReason: l.RejectReason,
		Timestamp:    l.Timestamp,
		PrevHash:     l.PrevHash,
		Hash:         l.Hash,
	}
}

func eventKindOf(t protocol.LogType) EventKind {
	switch t {
	case protocol.LogTypeOpen:
		return KindOrderOpen
	case protocol.LogTypeMatch:
		return KindTrade
	case protocol.LogTypeCancel:
		return KindOrderCancel
	case protocol.LogTypeAmend:
		return KindOrderAmend
	case protocol.LogTypeReject:
		return KindOrderReject
	}
	return EventKind(t)
}
