package accounts

import "sync"

// Stream 是进程内事件流（channel 模拟 MQ）：上游 relay 投递账户事件批次，
// 下游 Ledger 消费。单生产者 + 单消费者，channel 保证 FIFO——每个市场的事件
// 顺序与簿内 seq_id 一致。
//
// 这是"不接外部依赖"的一档实现；语义上等价于一个单分区、单消费者组的
// 消息队列 topic，将来换 Kafka 时只需替换本类型的实现。
type Stream struct {
	ch     chan []Event
	closed chan struct{}
	once   sync.Once
}

// NewStream 创建一个容量为 buf（以批次为单位）的事件流。
func NewStream(buf int) *Stream {
	return &Stream{ch: make(chan []Event, buf), closed: make(chan struct{})}
}

// Send 投递一批账户事件。流关闭后投递被丢弃（停机竞态：正常顺序是先停引擎、
// 再关流，走到这里的只有关闭途中的尾部批次）。
func (s *Stream) Send(evs []Event) {
	if len(evs) == 0 {
		return
	}
	select {
	case s.ch <- evs:
	case <-s.closed:
	}
}

// C 返回消费端通道。
func (s *Stream) C() <-chan []Event { return s.ch }

// Done 在 Close 后关闭，供消费者退出循环。
func (s *Stream) Done() <-chan struct{} { return s.closed }

// Close 关闭流。注意不 close 数据通道（避免关闭竞态下 Send panic）；
// 消费者应在 Done 后排尽 C 中剩余批次再退出。
func (s *Stream) Close() {
	s.once.Do(func() { close(s.closed) })
}
