// Package analytics 是订单簿域事件的独立分析消费者，与 accounts（账户/账本）
// 平级：两者都由 orderlog.Relay 从同一事件流扇出，各自定义域内契约。
//
// analytics 不消费 accounts.Event（账户域私有契约，且翻译丢了 TradeID/
// OldPrice/OldSize），而是定义自己的 Event，从 orderlog.OrderBookLog 原样
// 翻译，保留全量字段。store 子包把事件投影成影子统计表（分钟桶聚合、
// 活跃用户、影子订单簿快照），供 tools/agent 做确定性取数。
//
// 故障语义：消费 fail-stop（缺口/断链即 halted，不再消费也永不阻塞交易
// 路径）；恢复方式是 store.Reset 清影子表后全量重放。
package analytics

import (
	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
)

// Event 是分析域的输入契约：由订单簿域的 OrderBookLog 在发布边界翻译而来，
// 保留全部字段（与 accounts.Event 不同，TradeID/Amount/OldPrice/OldSize 不丢），
// 分析侧只依赖本结构，不依赖撮合引擎的内部表示。
//
// SeqID / PrevHash / Hash 原样继承订单簿的每市场事件序号与哈希链，
// 消费端继续用它们做幂等去重、缺口检测与断链校验。
type Event struct {
	SeqID        uint64
	Type         protocol.LogType
	MarketID     string
	Side         common.Side
	Price        udecimal.Decimal
	Size         udecimal.Decimal
	Amount       udecimal.Decimal // 仅 match 有值（Price*Size，quote 成交额）
	TradeID      uint64           // 仅 match 有值
	OrderID      string
	UserID       uint64
	OrderType    common.OrderType
	MakerOrderID string
	MakerUserID  uint64
	OldPrice     udecimal.Decimal // 仅 amend 有值
	OldSize      udecimal.Decimal // 仅 amend 有值（旧剩余量）
	RejectReason protocol.RejectReason
	Timestamp    int64 // UnixNano（撮合指令时间）

	PrevHash uint64
	Hash     uint64
}

// EventFromLog 把订单簿事件翻译为分析域事件（内部事件 → 集成事件）。
// 翻译同时完成拷贝：上游的 log 是池化对象，发布返回后即被回收。
func EventFromLog(l *orderlog.OrderBookLog) Event {
	return Event{
		SeqID:        l.SeqID,
		Type:         l.Type,
		MarketID:     l.MarketID,
		Side:         l.Side,
		Price:        l.Price,
		Size:         l.Size,
		Amount:       l.Amount,
		TradeID:      l.TradeID,
		OrderID:      l.OrderID,
		UserID:       l.UserID,
		OrderType:    l.OrderType,
		MakerOrderID: l.MakerOrderID,
		MakerUserID:  l.MakerUserID,
		OldPrice:     l.OldPrice,
		OldSize:      l.OldSize,
		RejectReason: l.RejectReason,
		Timestamp:    l.Timestamp,
		PrevHash:     l.PrevHash,
		Hash:         l.Hash,
	}
}
