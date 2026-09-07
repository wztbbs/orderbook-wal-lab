package orderlog

// Sink 是订单簿事件的下游接收端（领域无关）。Relay 把每批事件原样投递给
// 每个 sink，各 sink 自行决定翻译与消费方式（账户域、分析域等）。
//
// 契约与 PublishLog 一致：实现方必须在 Send 返回前同步处理完，或对 logs 做
// 完整值拷贝。切片与元素都是池化对象，Publish 返回后被回收，禁止持有引用。
type Sink interface {
	Send(logs []*OrderBookLog)
}

// Relay 是订单簿事件的通用分发器：每批事件先交给事件日志（journal，事实源），
// 再逐个投递给各领域 sink。它实现 PublishLog，作为撮合引擎的事件落地端。
//
// Relay 在簿的消费协程上被同步调用，自身不持有状态；所有下游都是 channel
// 驱动的异步消费者，热路径只付出各 sink 的拷贝/入队开销。
type Relay struct {
	journal PublishLog // 事件日志（可为 nil，纯测试场景跳过落库）
	sinks   []Sink
}

// NewRelay 构造分发管道：journal 是事件日志落地端，sinks 是各领域接收端。
func NewRelay(journal PublishLog, sinks ...Sink) *Relay {
	return &Relay{journal: journal, sinks: sinks}
}

// Publish 处理一批订单簿事件：先落库，再逐 sink 投递。
func (r *Relay) Publish(logs []*OrderBookLog) {
	if len(logs) == 0 {
		return
	}
	// 1. 事件先落库（事实源）
	if r.journal != nil {
		r.journal.Publish(logs)
	}
	// 2. 分发给各领域 sink
	for _, s := range r.sinks {
		s.Send(logs)
	}
}
