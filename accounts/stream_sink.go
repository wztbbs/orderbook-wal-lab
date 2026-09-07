package accounts

import "orderbook-wal-lab/orderlog"

// StreamSink 是账户域的 orderlog.Sink 实现：把订单簿事件翻译成账户域事件
// （eventFromLog 完成值拷贝，满足池化契约）后投递到账户事件流。
type StreamSink struct {
	stream *Stream
}

// NewStreamSink 构造账户域 sink，投递目标为账户事件流。
func NewStreamSink(s *Stream) *StreamSink {
	return &StreamSink{stream: s}
}

// Send 翻译并投递一批订单簿事件。
func (s *StreamSink) Send(logs []*orderlog.OrderBookLog) {
	evs := make([]Event, 0, len(logs))
	for _, l := range logs {
		evs = append(evs, eventFromLog(l))
	}
	s.stream.Send(evs)
}
