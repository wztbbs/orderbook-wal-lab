package analytics

import "orderbook-wal-lab/orderlog"

// streamSink 是分析域的 orderlog.Sink 实现：把订单簿事件翻译成分析域事件
// （EventFromLog 完成值拷贝，满足池化契约）后投递到分析事件流。
type streamSink struct {
	stream *Stream
}

// NewStreamSink 构造分析域 sink，投递目标为分析事件流。
func NewStreamSink(s *Stream) orderlog.Sink {
	return &streamSink{stream: s}
}

// Send 翻译并投递一批订单簿事件。
func (s *streamSink) Send(logs []*orderlog.OrderBookLog) {
	evs := make([]Event, 0, len(logs))
	for _, l := range logs {
		evs = append(evs, EventFromLog(l))
	}
	s.stream.Send(evs)
}
